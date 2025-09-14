package service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import config.ServiceCredential;
import org.apache.http.HttpResponse;
import org.apache.http.client.HttpClient;
import org.apache.http.client.config.RequestConfig;
import org.apache.http.client.methods.HttpGet;
import org.apache.http.client.methods.HttpPost;
import org.apache.http.entity.StringEntity;
import org.apache.http.impl.client.DefaultHttpRequestRetryHandler;
import org.apache.http.impl.client.HttpClientBuilder;
import org.apache.http.util.EntityUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.S3Exception;

import java.io.IOException;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.TimeUnit;

public class SalesforceService {

    private final String clientId;
    private final String clientSecret;
    private final String username;
    private final String password;
    private final String loginUrl;

    // Runtime values
    private String accessToken;
    private String instanceUrl;
    private final HttpClient httpClient;
    private final ObjectMapper objectMapper;
    private Map<String, List<String>> eventName;
    private OffsetDateTime index;
    private static final Logger logger = LoggerFactory.getLogger(SalesforceService.class);
    private final S3Client s3Client;
    /**
     * Constructor - Load configuration from .env file
     */
    public SalesforceService() {
        // Load environment variables
        Map<String,String> lc = ServiceCredential.loginProperties(true);

        this.clientId = lc.get("client");
        this.clientSecret = lc.get("secret");
        this.username = lc.get("username");
        this.password = lc.get("password");
        this.loginUrl = lc.get("url");

        this.httpClient = HttpClientBuilder.create().setDefaultRequestConfig(RequestConfig.custom()
                        .setConnectTimeout(5000)            // 5 seconds
                        .setSocketTimeout(30000)            // 30 seconds
                        .setConnectionRequestTimeout(5000) // 5 seconds
                        .build())
                        .setMaxConnTotal(5)
                        .setMaxConnPerRoute(5)
                        .evictIdleConnections(2, TimeUnit.MINUTES)
                        .evictExpiredConnections()
                        .setConnectionTimeToLive(30, TimeUnit.MINUTES)
                        .setRetryHandler(new DefaultHttpRequestRetryHandler(1, true))
                        .build();
        this.objectMapper = new ObjectMapper();
        this.eventName = new HashMap<>();
        this.index = null;
        this.s3Client = S3Client.builder().region(Region.US_EAST_2).build();
        // Validate configuration
        validateConfiguration();
    }

    /**
     * Validate that all required configuration is present
     */
    private void validateConfiguration() {
        if (clientId == null || clientId.isEmpty()) {
            throw new IllegalStateException("CLIENT_ID not found in .env file");
        }
        if (clientSecret == null || clientSecret.isEmpty()) {
            throw new IllegalStateException("CLIENT_SECRET not found in .env file");
        }
        if (username == null || username.isEmpty()) {
            throw new IllegalStateException("SF_USERNAME not found in .env file");
        }
        if (password == null || password.isEmpty()) {
            throw new IllegalStateException("SF_PASSWORD not found in .env file");
        }

        System.out.println("✅ Configuration loaded successfully");
    }

    /**
     * Step 1: Authenticate using Username-Password OAuth Flow
     */
    public void authenticate() throws Exception {

        String authUrl = loginUrl + "/services/oauth2/token";
        HttpPost post = new HttpPost(authUrl);

        // Build the OAuth request body
        String requestBody = String.format(
                "grant_type=password&client_id=%s&client_secret=%s&username=%s&password=%s",
                URLEncoder.encode(clientId, StandardCharsets.UTF_8),
                URLEncoder.encode(clientSecret, StandardCharsets.UTF_8),
                URLEncoder.encode(username, StandardCharsets.UTF_8),
                URLEncoder.encode(password, StandardCharsets.UTF_8)
        );

        post.setEntity(new StringEntity(requestBody));
        post.setHeader("Content-Type", "application/x-www-form-urlencoded");
        post.setHeader("Accept", "application/json");

        HttpResponse response = httpClient.execute(post);
        String responseBody = EntityUtils.toString(response.getEntity());

        if (response.getStatusLine().getStatusCode() == 200) {
            // Parse the OAuth response
            JsonNode jsonResponse = objectMapper.readTree(responseBody);
            this.accessToken = jsonResponse.get("access_token").asText();
            this.instanceUrl = jsonResponse.get("instance_url").asText();

            logger.info("✅ Authentication successful!");

        } else {
            // Handle authentication errors
            logger.error("Authentication failed! Status: {}", response.getStatusLine());

            JsonNode error = objectMapper.readTree(responseBody);
            if (error.has("error_description")) {
                logger.error("Error: {}", error.get("error_description").asText());

                // Common error solutions
                if (responseBody.contains("authentication failure")) {
                    logger.error("authentication failure");
                }
            }
            throw new Exception("Authentication failed: " + responseBody);
        }
    }

    /**
     * Step 2: Query EventLogFile records
     */
    public void queryEventLogFiles() throws Exception {

        String soql = getSoql();

        String encodedQuery = URLEncoder.encode(soql, StandardCharsets.UTF_8);
        String queryUrl = instanceUrl + "/services/data/v59.0/query?q=" + encodedQuery;

        HttpGet get = new HttpGet(queryUrl);
        get.setHeader("Authorization", "Bearer " + accessToken);
        get.setHeader("Accept", "application/json");

        HttpResponse response = httpClient.execute(get);
        String responseBody = EntityUtils.toString(response.getEntity());

        if (response.getStatusLine().getStatusCode() == 200) {
            JsonNode jsonResponse = objectMapper.readTree(responseBody);
            processQueryResults(jsonResponse);
        } else {
            handleApiError(response, responseBody);
        }
    }

    /**
     * Process and display query results
     */
    private void processQueryResults(JsonNode response) throws Exception {

        int totalSize = response.get("totalSize").asInt();
        ArrayNode records = (ArrayNode) response.get("records");

        logger.info("   Total records found: {}", totalSize);

        if (totalSize == 0) {
            logger.info("No EventLogFile records found");
            return;
        }

        for (JsonNode record : records) {
            //String id = record.get("Id").asText();
            String eventType = record.get("EventType").asText();
            String logDateStr = record.get("LogDate").asText();
            OffsetDateTime logDate = OffsetDateTime.parse(logDateStr, DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSSZ"));
            String logFile = null;
            // long fileSize = record.get("LogFileLength").asLong();

            if(record.has("LogFile") && !record.get("LogFile").isNull()){
                logFile = record.get("LogFile").asText();
                eventName.computeIfAbsent(eventType, k -> new ArrayList<>()).add(logFile);
            }
            System.out.println(" index "+index);
            if (index == null || logDate.isAfter(index)) {
                index = logDate;
            }
        }

        logger.info("index : {}", index);

        for (Map.Entry<String, List<String>> entry : eventName.entrySet()) {
            String eventType = entry.getKey();
            List<String> logs = entry.getValue();
            // Make batch requests for this specific EventType
            try {
                queryLogfiles(eventType, logs);
            } catch (IOException e) {
                logger.error("Failed to process logs for {} : {}", eventType, e.getMessage());
            }
        }
        if(!eventName.isEmpty()){
            eventName.clear();
        }
    }

    private String getSoql() {

        String formattedDate = getDate();

        return String.format(
                "SELECT Id,EventType, LogDate, LogFileLength, LogFile, LogFileFieldNames, CreatedDate " +
                        "FROM EventLogFile " +
                        "WHERE LogDate > %s " +
                        "AND Interval = 'Hourly' " +
                        "AND EventType NOT IN ('RestApi','Login','Logout','AuraRequest','ApiTotalUsage','LightningPerformance','URI','LightningInteraction','DatabaseSave','UiTelemetryNavigationTiming','UiTelemetryResourceTiming','OneCommerceUsage') " +
                        "ORDER BY LogDate DESC",
                formattedDate
        );
    }

    private String getDate(){

        OffsetDateTime today = OffsetDateTime.now();
        OffsetDateTime dateFilter = (index != null) ? index : today;
        DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss'.000Z'");

        return dateFilter.format(formatter);
    }

    public void queryLogfiles(String eventType, List<String> logFileUrl) throws IOException {

        for (String  url: logFileUrl) {
            String logfileURL = instanceUrl + url;
            String[] parts = logfileURL.split("/");
            String id = parts[8];
            HttpGet get = new HttpGet(logfileURL);
            get.setConfig(RequestConfig.custom().setSocketTimeout(120000).build()); //2 minutes
            get.setHeader("Authorization", "Bearer " + accessToken);
            get.setHeader("Content-Type", "text/csv");
            HttpResponse response = httpClient.execute(get);
            String csvContent = EntityUtils.toString(response.getEntity());
            if (response.getStatusLine().getStatusCode() == 200) {
                //logger.info("log files retrieved {}", eventType);
                processLogFile(csvContent,eventType,id);
            } else {
                throw new IOException("Failed to retrieve log file for " + eventType + " Status: " + response.getStatusLine().getStatusCode());
            }
        }
    }

    private void processLogFile(String csvContent, String eventType, String id) throws IOException {

        OffsetDateTime now = OffsetDateTime.now();
        int year = now.getYear();
        int month = now.getMonthValue();
        int day = now.getDayOfMonth();

        String s3Key = String.format("%s/year=%d/month=%02d/day=%02d/%s_%s.csv", eventType, year, month, day, eventType, id);

        // Upload to S3
        try {
            s3Client.putObject(PutObjectRequest.builder()
                            .bucket("salesforce-events-xx")
                            .key(s3Key)
                            .contentType("text/csv")
                            .build(),
                    RequestBody.fromString(csvContent));

            logger.info("Uploaded {} to S3: {}", eventType, s3Key);
        } catch (S3Exception e) {
            throw new IOException("Failed to upload to S3: " + e.getMessage(), e);
        }
    }

    /**
     * Handle API errors
     */
    private void handleApiError(HttpResponse response, String responseBody) {
        logger.error("\n❌ API Error!");
        logger.error("Status: {}", response.getStatusLine());

        try {
            JsonNode error = objectMapper.readTree(responseBody);
            if (error.isArray() && !error.isEmpty()) {
                JsonNode firstError = error.get(0);
                logger.error("Error Code: {}", firstError.get("errorCode").asText());
                logger.error("Message: {}", firstError.get("message").asText());
            }
        } catch (Exception e) {
            logger.error("Response: {}", responseBody);
        }
    }

//    public static void main(String[] args) {
//
//
//        try {
//            SalesforceService client = new SalesforceService();
//
//            // Step 1: Authenticate
//            client.authenticate();
//
//            // Step 4: Query and display EventLogFile records
//            client.queryEventLogFiles();
//
//            System.out.println("\n✅ All operations completed successfully!");
//
//        } catch (Exception e) {
//            System.err.println("\n❌ Error occurred:");
//            System.err.println("   " + e.getMessage());
//            e.printStackTrace();
//        }
//    }

}




