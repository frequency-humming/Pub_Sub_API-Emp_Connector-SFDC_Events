package service;

import java.util.HashMap;
import java.util.Map;

import config.ServiceCredential;
import model.GuestUser;
import org.hibernate.Session;
import org.hibernate.SessionFactory;
import org.hibernate.Transaction;
import org.hibernate.cfg.Configuration;
import org.hibernate.resource.transaction.spi.TransactionStatus;


public class DatabaseService {

    private static final SessionFactory sessionFactory = buildSessionFactory();

    private static SessionFactory buildSessionFactory() {
        Map<String,String> dbConfig = ServiceCredential.dbConnection();
        Configuration configuration = new Configuration();
        configuration.setProperty("connection.driver_class", "org.postgresql.Driver");
        configuration.setProperty("hibernate.dialect", "org.hibernate.dialect.PostgreSQLDialect");
        configuration.setProperty("hibernate.connection.url", dbConfig.get("database"));
        configuration.setProperty("hibernate.connection.username", dbConfig.get("username"));
        configuration.setProperty("hibernate.connection.password", dbConfig.get("password"));
        configuration.setProperty("hibernate.connection.provider_class",
                "org.hibernate.hikaricp.internal.HikariCPConnectionProvider");
        configuration.setProperty("hibernate.hikari.maximumPoolSize", "5");
        configuration.setProperty("hibernate.hikari.minimumIdle", "2");
        configuration.setProperty("hibernate.hikari.connectionTimeout", "20000");
        configuration.setProperty("hibernate.hikari.idleTimeout", "300000");
        configuration.setProperty("hibernate.hikari.maxLifetime", "1200000");
        configuration.setProperty("hibernate.current_session_context_class", "thread");
        configuration.setProperty("hibernate.show_sql", "true");
        configuration.setProperty("hibernate.format_sql", "true");
        configuration.addAnnotatedClass(GuestUser.class);
        return configuration.buildSessionFactory();
    }

    public void dataProcess(Map<String, String> rec) {
        HashMap<String, String> map = new HashMap<String, String>(rec);
        map.forEach((k, v) -> System.out.println("key : " + k + " value : " + v));
        if (!map.isEmpty()) {
            getCurrentSession(map);
        }
    }

    public void getCurrentSession(HashMap<String, String> map) {
        Transaction tx = null;
        try (Session session = sessionFactory.openSession()) {
            tx = session.beginTransaction();
            GuestUser user = new GuestUser(map.get("App__c"),map.get("UserIP__c"),map.get("Image_Type__c"),map.get("LoginType__c"),map.get("CreatedById"));
            session.persist(user);
            tx.commit();
        } catch (Exception e) {
            if (tx != null && tx.getStatus() == TransactionStatus.ACTIVE) {
                tx.rollback();
            }
            e.printStackTrace();
        }
    }

    public static void shutdown() {
        try {
            if (sessionFactory != null && !sessionFactory.isClosed()) {
                sessionFactory.close();
                System.out.println("SessionFactory closed successfully");
            }
        } catch (Exception e) {
            System.out.println("Error closing SessionFactory" + e);
        }
    }

}
