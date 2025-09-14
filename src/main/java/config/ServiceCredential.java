package config;

import java.io.IOException;
import java.io.InputStream;
import java.util.*;

import org.apache.commons.configuration.ConfigurationException;
import org.apache.commons.configuration.PropertiesConfiguration;
import org.jasypt.encryption.pbe.StandardPBEStringEncryptor;
import org.jasypt.iv.RandomIvGenerator;
import org.jasypt.properties.EncryptableProperties;
import org.jasypt.util.text.AES256TextEncryptor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


public class ServiceCredential {

    private static String database;
    private static final Logger logger = LoggerFactory.getLogger(ServiceCredential.class);

    public static Map<String,String> loginProperties(boolean connectedApp) {
        Map<String,String> lc = new HashMap<>();
        try {
            String preProp = decrypt(false);
            StandardPBEStringEncryptor encryptor = new StandardPBEStringEncryptor();
            encryptor.setPassword(preProp);
            encryptor.setAlgorithm("PBEWithHMACSHA512AndAES_256");
            encryptor.setIvGenerator(new RandomIvGenerator());
            Properties props = new EncryptableProperties(encryptor);

            InputStream inputStream = ServiceCredential.class.getClassLoader().getResourceAsStream("application.properties");
            if (inputStream == null) {
                logger.error("application.properties file not found in resources");
                return lc;
            }
            props.load(inputStream);
            inputStream.close();

            lc.put("url",props.getProperty("salesforce.url"));
            lc.put("username",props.getProperty("salesforce.username"));
            lc.put("password",props.getProperty("salesforce.password"));
            if(connectedApp){
                lc.put("client",props.getProperty("CLIENT_ID"));
                lc.put("secret",props.getProperty("CLIENT_SECRET"));
            }
        } catch (IOException e) {
            logger.error(String.valueOf(e));
        }
        return lc;
    }

    public static String decrypt(boolean db) {
        String prop = null;
        try {
            PropertiesConfiguration config = new PropertiesConfiguration();

            InputStream inputStream = ServiceCredential.class.getClassLoader().getResourceAsStream("application.properties");
            if (inputStream == null) {
                System.err.println("application.properties file not found in resources");
                return null;
            }
            config.load(inputStream);
            inputStream.close();

            if (db) {
                String connection = config.getString("db.postgres.connection");
                String port = config.getString("db.postgres.port");
                String table = config.getString("db.postgres.database");
                database = connection + System.getenv("HOSTNAME") + port + table;
                //database = connection + "localhost" + port + table;
                String key = config.getString("db.postgres.key");
                return key;
            } else {
                String key = config.getString("salesforce.secret");
                String env = config.getString("salesforce.env.key");
                AES256TextEncryptor textEncryptor = new AES256TextEncryptor();
                textEncryptor.setPassword(key);
                prop = textEncryptor.decrypt(env);
            }

        } catch (ConfigurationException | IOException e) {
            logger.error(String.valueOf(e));
        }
        return prop;
    }

    public static Map<String,String> dbConnection() {
        Map<String,String> dblc = new HashMap<>();
        try {
            String dbkey = decrypt(true);
            StandardPBEStringEncryptor encryptor = new StandardPBEStringEncryptor();
            encryptor.setPassword(dbkey);
            encryptor.setAlgorithm("PBEWithHMACSHA512AndAES_256");
            encryptor.setIvGenerator(new RandomIvGenerator());
            Properties props = new EncryptableProperties(encryptor);

            InputStream inputStream = ServiceCredential.class.getClassLoader().getResourceAsStream("application.properties");
            if (inputStream == null) {
                System.err.println("application.properties file not found in resources");
                return dblc;
            }
            props.load(inputStream);
            inputStream.close();

            dblc.put("username",props.getProperty("db.postgres.username"));
            dblc.put("password",props.getProperty("db.postgres.password"));
            dblc.put("database",database);
        } catch (IOException e) {
            logger.error(String.valueOf(e));
        }
        return dblc;
    }
}