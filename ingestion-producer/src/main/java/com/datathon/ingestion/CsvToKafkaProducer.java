package com.datathon.ingestion;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.opencsv.CSVReader;
import com.opencsv.CSVReaderBuilder;
import com.opencsv.exceptions.CsvValidationException;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.FileReader;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.*;
import java.util.stream.Stream;

public class CsvToKafkaProducer {
    private static final Logger log = LoggerFactory.getLogger(CsvToKafkaProducer.class);

    private static final Set<String> DATE_COLUMNS = Set.of(
        "order_date", "signup_date", "ship_date", "delivery_date",
        "return_date", "review_date", "snapshot_date", "date",
        "start_date", "end_date", "Date"
    );

    private static final DateTimeFormatter INPUT_DATE_FORMAT = DateTimeFormatter.ofPattern("yyyy-MM-dd");
    private static final DateTimeFormatter OUTPUT_DATE_FORMAT = DateTimeFormatter.ofPattern("yyyy-MM-dd");

    private final KafkaProducer<String, String> producer;
    private final ObjectMapper objectMapper;
    private final Path dataPath;

    public CsvToKafkaProducer(String bootstrapServers, String dataPathStr) {
        this.dataPath = Paths.get(dataPathStr);
        this.objectMapper = new ObjectMapper();

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        props.put(ProducerConfig.LINGER_MS_CONFIG, 10);
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, 16384);
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "snappy");
        props.put(ProducerConfig.CLIENT_ID_CONFIG, "datathon-csv-producer");

        this.producer = new KafkaProducer<>(props);
    }

    public void ingestAll() throws IOException {
        if (!Files.exists(dataPath)) {
            log.error("Data path does not exist: {}", dataPath);
            System.exit(1);
        }

        try (Stream<Path> files = Files.walk(dataPath)) {
            files.filter(Files::isRegularFile)
                 .filter(path -> path.toString().endsWith(".csv"))
                 .forEach(this::ingestFile);
        }

        producer.flush();
        log.info("=== Ingestion complete ===");
    }

    private void ingestFile(Path csvFile) {
        String fileName = csvFile.getFileName().toString();
        String baseName = fileName.replace(".csv", "");
        String topic = "raw_" + baseName;

        log.info("Processing: {} → topic: {}", csvFile, topic);

        try (CSVReader reader = new CSVReaderBuilder(new FileReader(csvFile.toFile()))
                .withSkipLines(0)
                .build()) {

            String[] headers = reader.readNext();
            if (headers == null) {
                log.warn("Empty file: {}", csvFile);
                return;
            }

            String[] row;
            long rowCount = 0;
            long errorCount = 0;

            while ((row = reader.readNext()) != null) {
                try {
                    String json = rowToJson(headers, row);
                    String key = baseName + "_" + rowCount;

                    ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, json);
                    producer.send(record, (metadata, exception) -> {
                        if (exception != null) {
                            log.error("Failed to send record: {}", exception.getMessage());
                        }
                    });

                    rowCount++;
                    if (rowCount % 50000 == 0) {
                        log.info("  {}: {} rows sent", baseName, rowCount);
                    }
                } catch (Exception e) {
                    errorCount++;
                    if (errorCount <= 5) {
                        log.warn("  Skipping malformed row {} in {}: {}", rowCount, fileName, e.getMessage());
                    }
                }
            }

            log.info("  {}: Complete — {} rows sent, {} errors", baseName, rowCount, errorCount);

        } catch (IOException | CsvValidationException e) {
            log.error("Failed to read file {}: {}", csvFile, e.getMessage(), e);
        }
    }

    String rowToJson(String[] headers, String[] values) {
        ObjectNode node = objectMapper.createObjectNode();

        for (int i = 0; i < headers.length && i < values.length; i++) {
            String header = headers[i].trim();
            String value = values[i].trim();

            if (value.isEmpty()) {
                node.putNull(header);
            } else if (DATE_COLUMNS.contains(header)) {
                String normalized = normalizeDate(value);
                node.put(header, normalized);
            } else {
                node.put(header, value);
            }
        }
        return node.toString();
    }

    static String normalizeDate(String raw) {
        if (raw == null || raw.isEmpty()) return null;
        try {
            LocalDate date = LocalDate.parse(raw, INPUT_DATE_FORMAT);
            return date.format(OUTPUT_DATE_FORMAT);
        } catch (DateTimeParseException e) {
            try {
                LocalDate date = LocalDate.parse(raw, DateTimeFormatter.ofPattern("M/d/yyyy"));
                return date.format(OUTPUT_DATE_FORMAT);
            } catch (DateTimeParseException e2) {
                return raw;
            }
        }
    }

    public void close() {
        producer.close();
    }

    // ── Entry point ──────────────────────────────────────────────
    public static void main(String[] args) throws IOException {
        String dataPath = System.getenv("DATA_PATH");
        String bootstrapServers = System.getenv("KAFKA_BOOTSTRAP_SERVERS");

        if (dataPath == null || bootstrapServers == null) {
            if (args.length >= 2) {
                dataPath = args[0];
                bootstrapServers = args[1];
            } else {
                System.err.println("Usage: java -jar ingestion-producer-fat.jar <data-path> <kafka-bootstrap-servers>");
                System.err.println("  Or set env vars: DATA_PATH, KAFKA_BOOTSTRAP_SERVERS");
                System.exit(1);
            }
        }

        log.info("Starting CSV-to-Kafka ingestion");
        log.info("  Data path: {}", dataPath);
        log.info("  Kafka bootstrap servers: {}", bootstrapServers);

        CsvToKafkaProducer producer = new CsvToKafkaProducer(bootstrapServers, dataPath);
        try {
            producer.ingestAll();
        } finally {
            producer.close();
        }
    }
}
