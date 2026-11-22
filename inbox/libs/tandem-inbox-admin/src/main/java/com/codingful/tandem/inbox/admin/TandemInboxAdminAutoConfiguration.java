package com.codingful.tandem.inbox.admin;

import com.codingful.tandem.inbox.admin.internal.AdminEnabled;
import com.codingful.tandem.inbox.admin.internal.AdminExceptionHandler;
import com.codingful.tandem.inbox.admin.internal.AdminPathExceptionResolver;
import com.codingful.tandem.inbox.admin.internal.AdminTransactions;
import com.codingful.tandem.inbox.admin.internal.MarksController;
import com.codingful.tandem.inbox.admin.internal.OperationsController;
import com.codingful.tandem.inbox.admin.internal.SpringAdminTransactions;
import com.codingful.tandem.inbox.core.port.InboxAdmin;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Conditional;
import org.springframework.transaction.PlatformTransactionManager;

/**
 * The autoconfiguration of the Admin API (LLD-admin §2.3). Served only when {@code tandem.inbox.admin.enabled}
 * is exactly {@code true} (ignoring case), in a servlet web application with an {@link InboxAdmin}, which
 * {@code tandem-inbox-spring} provides. It ships the endpoints, not their security: the host secures them.
 *
 * <p>Ordered after the inbox's own autoconfiguration, named by string so that this module needs nothing of it
 * at class loading. The base path, {@code tandem.inbox.admin.base-path}, defaults to {@code /tandem-inbox/admin};
 * the operations are under {@code {base-path}/v1}.
 */
@AutoConfiguration(afterName = {
        "com.codingful.tandem.inbox.spring.TandemInboxAutoConfiguration",
        "org.springframework.boot.autoconfigure.transaction.TransactionAutoConfiguration",   // Spring Boot 3.x
        "org.springframework.boot.transaction.autoconfigure.TransactionAutoConfiguration",   // Spring Boot 4.x
        "org.springframework.boot.autoconfigure.jdbc.DataSourceTransactionManagerAutoConfiguration",   // 3.x
        "org.springframework.boot.jdbc.autoconfigure.DataSourceTransactionManagerAutoConfiguration"})  // 4.x
@ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.SERVLET)
@ConditionalOnClass(name = "org.springframework.web.servlet.DispatcherServlet")
@Conditional(AdminEnabled.class)
@ConditionalOnBean(InboxAdmin.class)
public class TandemInboxAdminAutoConfiguration {

    private static final Logger LOG = LoggerFactory.getLogger("com.codingful.tandem.inbox.admin");

    /** Instantiated by Spring. */
    public TandemInboxAdminAutoConfiguration() {
    }

    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnBean(PlatformTransactionManager.class)
    AdminTransactions tandemInboxAdminTransactions(PlatformTransactionManager transactionManager) {
        return new SpringAdminTransactions(transactionManager);
    }

    @Bean
    MarksController tandemInboxAdminMarksController(InboxAdmin admin, AdminTransactions transactions) {
        return new MarksController(admin, transactions);
    }

    @Bean
    OperationsController tandemInboxAdminOperationsController(InboxAdmin admin, AdminTransactions transactions,
            @Value("${tandem.inbox.admin.base-path:" + AdminEnabled.DEFAULT_BASE_PATH + "}") String basePath) {
        LOG.info("Tandem Inbox Admin API served at {}/v1, with no authentication of its own: the application secures it",
                AdminEnabled.checkBasePath(basePath));
        return new OperationsController(admin, transactions);
    }

    @Bean
    AdminExceptionHandler tandemInboxAdminExceptionHandler() {
        return new AdminExceptionHandler();
    }

    @Bean
    AdminPathExceptionResolver tandemInboxAdminPathExceptionResolver(
            @Value("${tandem.inbox.admin.base-path:" + AdminEnabled.DEFAULT_BASE_PATH + "}") String basePath) {
        return new AdminPathExceptionResolver(AdminEnabled.checkBasePath(basePath));
    }
}
