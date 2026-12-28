package io.kestra.plugin.serdes.excel;

import java.io.BufferedOutputStream;
import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.net.URI;
import java.time.ZoneId;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.poi.ss.usermodel.*;

import com.github.pjfanning.xlsx.StreamingReader;

import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Metric;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.executions.metrics.Counter;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.models.tasks.Task;
import io.kestra.core.runners.RunContext;
import io.kestra.core.serializers.FileSerde;
import io.kestra.core.utils.ListUtils;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.PositiveOrZero;
import lombok.*;
import lombok.experimental.SuperBuilder;
import reactor.core.publisher.Flux;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Convert an Excel file to the Amazon ION format",
    description = """
        Reads Excel (.xlsx) files in streaming mode. Each sheet is written to \
        a separate ION file keyed by sheet name in the output map. \
        Supports configurable value rendering and date/time output format."""
)
@Plugin(
    examples = {
        @Example(
            full = true,
            title = "Convert an Excel file to the ION format.",
            code = """
                id: excel_to_ion
                namespace: company.team

                tasks:
                  - id: http_download
                    type: io.kestra.plugin.core.http.Download
                    uri: https://huggingface.co/datasets/kestra/datasets/raw/main/excel/Products.xlsx

                  - id: to_ion
                    type: io.kestra.plugin.serdes.excel.ExcelToIon
                    from: "{{ outputs.http_download.uri }}"
                """
        )
    },
    metrics = {
        @Metric(name = "sheets", description = "Number of sheets converted", type = Counter.TYPE),
    }
)
public class ExcelToIon extends Task implements RunnableTask<ExcelToIon.Output> {
    @Schema(
        title = "Source file URI"
    )
    @NotNull
    @PluginProperty(internalStorageURI = true, group = "main")
    private Property<String> from;

    @Schema(
        title = "The sheets title to be included"
    )
    @PluginProperty(group = "advanced")
    private Property<List<String>> sheetsTitle;

    @Schema(
        title = "The name of a supported character set"
    )
    @Builder.Default
    @PluginProperty(group = "processing")
    private Property<String> charset = Property.ofValue("UTF-8");

    @Schema(
        title = "Determines how values should be rendered in the output",
        description = "Possible values: FORMATTED_VALUE, UNFORMATTED_VALUE, FORMULA"
    )
    @Builder.Default
    @PluginProperty(group = "advanced")
    private Property<ValueRender> valueRender = Property.ofValue(ValueRender.UNFORMATTED_VALUE);

    @Schema(
        title = "How dates, times, and durations should be represented in the output",
        description = "Possible values: `UNFORMATTED_VALUE` (default — dates returned as ISO date strings), " +
            "`SERIAL_NUMBER` (Excel numeric serial date), or `FORMATTED_STRING` (locale-formatted string)."
    )
    @Builder.Default
    @PluginProperty(group = "advanced")
    private Property<DateTimeRender> dateTimeRender = Property.ofValue(DateTimeRender.UNFORMATTED_VALUE);

    @Schema(
        title = "Whether the first row should be treated as the header"
    )
    @Builder.Default
    @PluginProperty(group = "advanced")
    private Property<Boolean> header = Property.ofValue(true);

    @Schema(
        title = "Specifies if empty rows should be skipped"
    )
    @Builder.Default
    @PluginProperty(group = "advanced")
    private Property<Boolean> skipEmptyRows = Property.ofValue(false);

    @Schema(
        title = "Number of lines to skip at the start of the file. Useful if a table has a title and explanation in the first few rows"
    )
    @PositiveOrZero
    @PluginProperty(group = "advanced")
    @Builder.Default
    private int skipRows = 0;

    @Override
    public Output run(RunContext runContext) throws Exception {
        URI from = new URI(runContext.render(this.from).as(String.class).orElseThrow());

        try (Workbook workbook = StreamingReader.builder().rowCacheSize(1).open(runContext.storage().getFile(from))) {

            List<Sheet> sheets = new ArrayList<>();
            workbook.sheetIterator().forEachRemaining(sheets::add);

            // asList already renders the titles, but leaves the non-string items of an inline list as they are
            List<String> includedSheetsTitle = ((List<?>) ListUtils.emptyOnNull(runContext.render(this.sheetsTitle).asList(String.class)))
                .stream()
                .map(title -> Objects.toString(title, null))
                .toList();

            List<Sheet> selectedSheets = sheets.stream()
                .filter(sheet -> includedSheetsTitle.isEmpty() || includedSheetsTitle.contains(sheet.getSheetName()))
                .toList();

            runContext.metric(Counter.of("sheets", sheets.size()));

            Map<String, URI> uris = new HashMap<>();
            AtomicInteger rowsCount = new AtomicInteger();

            var renderedSkipEmptyRowsValue = runContext.render(this.skipEmptyRows).as(Boolean.class).orElseThrow();
            var renderedHeader = runContext.render(this.header).as(Boolean.class).orElseThrow();
            var renderedValueRender = runContext.render(this.valueRender).as(ValueRender.class).orElseThrow();
            var renderedDateTimeRender = runContext.render(this.dateTimeRender).as(DateTimeRender.class).orElseThrow();

            for (Sheet sheet : selectedSheets) {
                var sheetRawData = new ArrayList<>();
                var rowIterator = sheet.rowIterator();

                var headers = new ArrayList<>();
                var headerFirstColNum = 0;
                var lastColNum = -1;

                if (renderedHeader && rowIterator.hasNext()) {
                    var headerRow = rowIterator.next();
                    var skippedHeaderRows = new AtomicInteger();
                    while (skippedHeaderRows.get() < this.skipRows && rowIterator.hasNext()) {
                        headerRow = rowIterator.next();
                        skippedHeaderRows.incrementAndGet();
                    }

                    if (headerRow != null) {
                        headerFirstColNum = headerRow.getFirstCellNum();
                        lastColNum = headerRow.getLastCellNum();
                        for (int i = 0; i < lastColNum; i++) {
                            var cell = headerRow.getCell(i, Row.MissingCellPolicy.RETURN_BLANK_AS_NULL);
                            if (cell != null) {
                                headers.add(extractCellValue(cell, renderedValueRender, renderedDateTimeRender));
                            } else {
                                headers.add("Column" + i);
                            }
                        }
                    }
                }

                if (!renderedHeader) {
                    for (var i = 0; i < this.skipRows && rowIterator.hasNext(); i++) {
                        rowIterator.next();
                    }
                }

                if (lastColNum == -1 && rowIterator.hasNext()) {
                    var firstDataRow = rowIterator.next();
                    lastColNum = firstDataRow.getLastCellNum();
                    if (lastColNum == -1)
                        lastColNum = 0;
                    sheetRawData.add(processRow(firstDataRow, lastColNum, renderedValueRender, renderedSkipEmptyRowsValue, renderedDateTimeRender));
                }

                while (rowIterator.hasNext()) {
                    var row = rowIterator.next();
                    sheetRawData.add(processRow(row, lastColNum, renderedValueRender, renderedSkipEmptyRowsValue, renderedDateTimeRender));
                }

                rowsCount.addAndGet(sheetRawData.size());

                if (renderedHeader && !headers.isEmpty()) {
                    var startColNum = leftmostColumn(sheetRawData, headerFirstColNum);
                    var convertedSheet = getConvertedSheet(sheetRawData, headers, startColNum);
                    uris.put(sheet.getSheetName(), runContext.storage().putFile(this.store(runContext, convertedSheet)));
                } else {
                    uris.put(sheet.getSheetName(), runContext.storage().putFile(this.store(runContext, sheetRawData)));
                }
            }

            return Output.builder()
                .uris(uris)
                .size(rowsCount.get())
                .build();
        }
    }

    // columns left of the header are kept only if at least one data row has a value there
    private int leftmostColumn(List<Object> sheetRawData, int headerFirstColNum) {
        var leftmost = headerFirstColNum;
        for (var rowObj : sheetRawData) {
            var row = (List<?>) rowObj;
            var limit = Math.min(leftmost, row.size());
            for (int col = 0; col < limit; col++) {
                if (row.get(col) != null) {
                    leftmost = col;
                    break;
                }
            }
            if (leftmost == 0) {
                return 0;
            }
        }
        return leftmost;
    }

    private List<Object> getConvertedSheet(ArrayList<Object> sheetRawData, ArrayList<Object> headers, int startColNum) {
        var convertedSheet = new ArrayList<>();
        for (Object rowObj : sheetRawData) {
            List<Object> list = (List<Object>) rowObj;
            Map<String, Object> rowMap = new LinkedHashMap<>();
            for (int headerIndex = startColNum; headerIndex < headers.size(); headerIndex++) {
                String headerValue = String.valueOf(headers.get(headerIndex));
                Object cellValue = (headerIndex < list.size() && list.get(headerIndex) != null) ? list.get(headerIndex) : null;
                rowMap.put(headerValue, cellValue);
            }
            convertedSheet.add(rowMap);
        }
        return convertedSheet;
    }

    private List<Object> processRow(Row row, int lastCol, ValueRender valueRender, boolean skipEmptyRowsValue, DateTimeRender dateTimeRender) {
        List<Object> rowValues = new ArrayList<>();
        for (int col = 0; col < lastCol; col++) {
            var cell = row.getCell(col, Row.MissingCellPolicy.RETURN_BLANK_AS_NULL);
            if (cell == null || (cell.getCellType() == CellType.BLANK && skipEmptyRowsValue)) {
                rowValues.add(null);
            } else {
                rowValues.add(extractCellValue(cell, valueRender, dateTimeRender));
            }
        }
        return rowValues;
    }

    private Object extractCellValue(Cell cell, ValueRender valueRender, DateTimeRender dateTimeRender) {
        try {
            if (valueRender.equals(ValueRender.FORMATTED_VALUE)) {
                return getFormattedValue(cell, dateTimeRender);
            } else if (valueRender.equals(ValueRender.FORMULA)) {
                return getFormula(cell, dateTimeRender);
            } else {
                return getUnformattedValue(cell, dateTimeRender);
            }
        } catch (NumberFormatException e) {
            // some writers (e.g. openpyxl) persist a formula without evaluating it, leaving an empty
            // cached value that POI still reports as numeric, regardless of the render mode used;
            // fall back to the formula itself instead of crashing. A non-formula cell hitting this
            // means the file itself has a genuinely malformed numeric value, so let it surface.
            if (cell.getCellType() == CellType.FORMULA) {
                return cell.getCellFormula();
            }
            throw e;
        }
    }

    private Object getFormula(Cell cell, DateTimeRender dateTimeRender) {
        // getCachedFormulaResultType() is only valid on an actual formula cell (StreamingCell throws otherwise)
        if (cell.getCellType() != CellType.FORMULA) {
            return getUnformattedValue(cell, dateTimeRender);
        }
        return switch (cell.getCachedFormulaResultType()) {
            case NUMERIC -> convertNumeric(cell, dateTimeRender);
            case STRING -> cell.getRichStringCellValue().getString();
            case BOOLEAN -> cell.getBooleanCellValue();
            default -> null; // including ERROR, BLANK, etc
        };
    }

    private Object getFormattedValue(Cell cell, DateTimeRender dateTimeRender) {
        DataFormatter dataFormatter = new DataFormatter();
        // isCellDateFormatted() parses the raw value as a double under the streaming reader, so it is only safe for NUMERIC cells
        var effectiveType = cell.getCellType() == CellType.FORMULA ? cell.getCachedFormulaResultType() : cell.getCellType();
        if (effectiveType == CellType.NUMERIC && DateUtil.isCellDateFormatted(cell)) {
            return switch (dateTimeRender) {
                case SERIAL_NUMBER -> cell.getNumericCellValue();
                // formatCellValue() would return the formula text itself for a formula cell, so format the cached numeric value instead
                case FORMATTED_STRING -> dataFormatter.formatRawCellContents(cell.getNumericCellValue(), cell.getCellStyle().getDataFormat(), cell.getCellStyle().getDataFormatString());
                default -> cell.getDateCellValue();
            };
        }
        return dataFormatter.formatCellValue(cell); // STRING, BOOLEAN, FORMULA, BLANK, ERROR and non-date NUMERIC
    }

    private Object getUnformattedValue(Cell cell, DateTimeRender dateTimeRender) {
        return switch (cell.getCellType()) {
            case STRING -> cell.getStringCellValue();
            case BOOLEAN -> cell.getBooleanCellValue();
            case NUMERIC -> convertNumeric(cell, dateTimeRender);
            case FORMULA -> getFormula(cell, dateTimeRender);
            default -> null; // including ERROR, BLANK, etc
        };
    }

    private Object convertNumeric(Cell cell, DateTimeRender dateTimeRender) {
        if (DateUtil.isCellDateFormatted(cell)) {
            return switch (dateTimeRender) {
                case SERIAL_NUMBER -> cell.getNumericCellValue();
                case FORMATTED_STRING -> {
                    DataFormatter dataFormatter = new DataFormatter();
                    yield dataFormatter.formatCellValue(cell);
                }
                default -> {
                    var date = cell.getDateCellValue();
                    if (date != null) {
                        yield date.toInstant().atZone(ZoneId.systemDefault()).toLocalDate().toString();
                    } else {
                        yield null;
                    }
                }
            };
        }
        return cell.getNumericCellValue();
    }

    @Builder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(
            title = "URIs of files serialized in ION format from specific sheets",
            description = "Because this task can simultaneously read data from multiple sheets, " +
                "it will parse them in the key-value pair format: sheet_name: file_uri. " +
                "Therefore, to access data from Sheet1, use the output syntax: \"{{ outputs.task_id.uris.Sheet1 }}\""
        )
        private Map<String, URI> uris;

        @Schema(
            title = "The number of fetched rows"
        )
        private long size;
    }

    private File store(RunContext runContext, Collection<Object> values) throws IOException {
        File tempFile = runContext.workingDir().createTempFile(".ion").toFile();
        try (var output = new BufferedOutputStream(new FileOutputStream(tempFile), FileSerde.BUFFER_SIZE)) {
            var flux = Flux.fromIterable(values);
            FileSerde.writeAll(output, flux).block();
        }
        return tempFile;
    }
}
