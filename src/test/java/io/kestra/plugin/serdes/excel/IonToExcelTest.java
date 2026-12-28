package io.kestra.plugin.serdes.excel;

import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.net.URI;
import java.time.Instant;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;

import org.apache.poi.xssf.usermodel.XSSFWorkbook;
import org.junit.jupiter.api.Test;

import com.google.common.collect.ImmutableMap;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.serializers.FileSerde;
import io.kestra.core.storages.StorageInterface;
import io.kestra.core.tenant.TenantService;
import io.kestra.core.utils.IdUtils;
import io.kestra.core.utils.TestsUtils;
import io.kestra.plugin.serdes.SerdesUtils;

import bad.robot.excel.matchers.WorkbookMatcher;
import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;

@KestraTest
class IonToExcelTest {
    @Inject
    RunContextFactory runContextFactory;

    @Inject
    StorageInterface storageInterface;

    @Inject
    SerdesUtils serdesUtils;

    private void test(String inputIonResourcePath, String expectedExcelResourcePath, boolean header) throws Exception {
        URI inputUri = this.serdesUtils.resourceToStorageObject(SerdesUtils.resourceToFile(inputIonResourcePath));

        IonToExcel writer = IonToExcel.builder()
            .id(IonToExcelTest.class.getSimpleName())
            .type(IonToExcel.class.getName())
            .sheetsTitle(Property.ofValue("Worksheet"))
            .from(inputUri.toString())
            .header(Property.ofValue(header))
            .build();
        IonToExcel.Output excelOutput = writer.run(TestsUtils.mockRunContext(runContextFactory, writer, ImmutableMap.of()));

        XSSFWorkbook actual = new XSSFWorkbook(storageInterface.get(TenantService.MAIN_TENANT, null, (URI) excelOutput.getUri()));
        XSSFWorkbook expected = new XSSFWorkbook(new FileInputStream(SerdesUtils.resourceToFile(expectedExcelResourcePath)));
        assertThat(actual, WorkbookMatcher.sameWorkbook(expected));
    }

    @Test
    void header() throws Exception {
        this.test("excel/insurance_sample.ion", "excel/insurance_sample.xlsx", true);
    }

    @Test
    void noHeader() throws Exception {
        this.test("excel/insurance_sample.ion", "excel/insurance_sample_no_header.xlsx", false);
    }

    @Test
    void skipRows() throws Exception {
        File sourceFile = SerdesUtils.resourceToFile("excel/insurance_sample.xlsx");
        URI source = this.serdesUtils.resourceToStorageObject(sourceFile);

        ExcelToIon reader = ExcelToIon.builder()
            .id(ExcelToIonTest.class.getSimpleName())
            .type(ExcelToIon.class.getName())
            .from(Property.ofValue(source.toString()))
            .skipRows(4)
            .header(Property.ofValue(false))
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, reader, ImmutableMap.of());
        ExcelToIon.Output output = reader.run(runContext);

        assertThat(output.getSize(), is(2L));
    }

    @Test
    void large() throws Exception {
        final Long ROWS_COUNT = 10000L;

        File tempFile = File.createTempFile(this.getClass().getSimpleName().toLowerCase() + "_", ".ion");

        Map<String, Object> map = new HashMap<>();
        for (int i = 0; i < 100; i++) {
            map.put("key" + i, "value" + 1);
            map.put("int", 1);
        }

        try (FileOutputStream outputStream = new FileOutputStream(tempFile)) {
            for (int i = 0; i < ROWS_COUNT; i++) {
                FileSerde.write(outputStream, map);
            }
        }

        URI put = storageInterface.put(TenantService.MAIN_TENANT, null, URI.create("/" + IdUtils.create() + ".ion"), new FileInputStream(tempFile));

        IonToExcel writer = IonToExcel.builder()
            .id(IonToExcel.class.getSimpleName())
            .type(IonToExcel.class.getName())
            .from(put.toString())
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, writer, ImmutableMap.of());
        IonToExcel.Output output = writer.run(runContext);

        assertThat(output.getUri(), is(notNullValue()));
        assertThat(output.getSize(), is(ROWS_COUNT));

        ExcelToIon reader = ExcelToIon.builder()
            .id(ExcelToIonTest.class.getSimpleName())
            .type(ExcelToIon.class.getName())
            .from(Property.ofValue(output.getUri().toString()))
            .build();

        runContext = TestsUtils.mockRunContext(runContextFactory, reader, ImmutableMap.of());
        ExcelToIon.Output outputWriter = reader.run(runContext);

        assertThat(outputWriter.getSize(), is(ROWS_COUNT));
    }

    @Test
    void styles() throws Exception {
        final Long ROWS_COUNT = 10000L;

        File tempFile = File.createTempFile(this.getClass().getSimpleName().toLowerCase() + "_", ".ion");

        Map<String, Object> map = new HashMap<>();
        for (int i = 0; i < 100; i++) {
            map.put("key" + i, Instant.now());
        }

        try (FileOutputStream outputStream = new FileOutputStream(tempFile)) {
            for (int i = 0; i < ROWS_COUNT; i++) {
                FileSerde.write(outputStream, map);
            }
        }

        URI put = storageInterface.put(TenantService.MAIN_TENANT, null, URI.create("/" + IdUtils.create() + ".ion"), new FileInputStream(tempFile));

        IonToExcel writer = IonToExcel.builder()
            .id(IonToExcel.class.getSimpleName())
            .type(IonToExcel.class.getName())
            .from(put.toString())
            .styles(Property.ofValue(false))
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, writer, ImmutableMap.of());
        IonToExcel.Output output = writer.run(runContext);

        assertThat(output.getUri(), is(notNullValue()));
        assertThat(output.getSize(), is(ROWS_COUNT));

        ExcelToIon reader = ExcelToIon.builder()
            .id(ExcelToIonTest.class.getSimpleName())
            .type(ExcelToIon.class.getName())
            .from(Property.ofValue(output.getUri().toString()))
            .build();

        runContext = TestsUtils.mockRunContext(runContextFactory, reader, ImmutableMap.of());
        ExcelToIon.Output outputWriter = reader.run(runContext);

        assertThat(outputWriter.getSize(), is(ROWS_COUNT));
    }

    @Test
    void multiSheets() throws Exception {
        URI inputUri = this.serdesUtils.resourceToStorageObject(
            SerdesUtils.resourceToFile("excel/insurance_sample.ion")
        );

        IonToExcel writer = IonToExcel.builder()
            .id(IonToExcelTest.class.getSimpleName())
            .type(IonToExcel.class.getName())
            .sheetsTitle(Property.ofValue("Worksheet"))
            .from(
                Map.of(
                    "Worksheet_1", inputUri.toString(),
                    "Worksheet_2", inputUri.toString(),
                    "Worksheet_3", inputUri.toString()
                )
            )
            .build();

        IonToExcel.Output excelOutput = writer.run(
            TestsUtils.mockRunContext(
                runContextFactory,
                writer,
                ImmutableMap.of()
            )
        );

        XSSFWorkbook actual = new XSSFWorkbook(storageInterface.get(TenantService.MAIN_TENANT, null, excelOutput.getUri()));
        XSSFWorkbook expected = new XSSFWorkbook(
            new FileInputStream(
                SerdesUtils.resourceToFile("excel/insurance_sample_multiple_sheets.xlsx")
            )
        );
        assertThat(actual, WorkbookMatcher.sameWorkbook(expected));
    }

    @Test
    void stringFromAndSheetsTitleAreRenderedOnlyOnce() throws Exception {
        var writer = IonToExcel.builder()
            .id(IonToExcelTest.class.getSimpleName())
            .type(IonToExcel.class.getName())
            .from("{{ inputs.payload }}")
            .sheetsTitle(Property.ofExpression("{{ inputs.title }}"))
            .build();

        var inputs = ImmutableMap.<String, Object> of("title", "{{ 7 + 7 }}", "payload", "[{\"name\":\"{{ 7 * 7 }}\"}]");
        var excelOutput = writer.run(TestsUtils.mockRunContext(runContextFactory, writer, inputs));

        try (var actual = new XSSFWorkbook(storageInterface.get(TenantService.MAIN_TENANT, null, excelOutput.getUri()))) {
            assertThat(actual.getSheet("{{ 7 + 7 }}").getRow(1).getCell(0).getStringCellValue(), is("{{ 7 * 7 }}"));
        }
    }

    @Test
    void mapFromIsRenderedOnlyOnce() throws Exception {
        var inputUri = this.serdesUtils.resourceToStorageObject(SerdesUtils.resourceToFile("excel/insurance_sample.ion"));
        var from = new LinkedHashMap<String, String>();
        from.put("{{ inputs.title }}", "{{ inputs.payload }}");
        from.put("Stored", "{{ inputs.uri }}");
        from.put("Ignored", null);

        var writer = IonToExcel.builder()
            .id(IonToExcelTest.class.getSimpleName())
            .type(IonToExcel.class.getName())
            .from(from)
            .build();

        var inputs = ImmutableMap.<String, Object> of(
            "title", "{{ 7 + 7 }}",
            "payload", "{\"name\":\"{{ 7 * 7 }}\"}",
            "uri", inputUri.toString()
        );
        var excelOutput = writer.run(TestsUtils.mockRunContext(runContextFactory, writer, inputs));

        try (var actual = new XSSFWorkbook(storageInterface.get(TenantService.MAIN_TENANT, null, excelOutput.getUri()))) {
            assertThat(actual.getSheet("{{ 7 + 7 }}").getRow(1).getCell(0).getStringCellValue(), is("{{ 7 * 7 }}"));
            assertThat(actual.getSheet("Stored").getRow(0).getCell(0).getStringCellValue(), is("policyID"));
            assertThat(actual.getSheet("Ignored"), is(nullValue()));
        }
    }
}
