package com.deepstorage.data.s3;

import com.deepstorage.data.client.ChunkServiceClient;
import org.apache.catalina.connector.Connector;
import org.apache.coyote.http11.AbstractHttp11Protocol;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.tomcat.servlet.TomcatServletWebServerFactory;
import org.springframework.boot.web.server.WebServerFactoryCustomizer;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.Ordered;

import java.time.Clock;

/**
 * Opens the S3 port and puts {@link S3Gateway} in front of everything that arrives on it. Nothing
 * here exists unless {@code deepstorage.s3.enabled=true}.
 */
@Configuration
@EnableConfigurationProperties(S3Properties.class)
class S3ServerConfig {

    private static final Logger log = LoggerFactory.getLogger(S3ServerConfig.class);

    /** The S3 port's connector, held so the gateway can ask which port it actually bound. */
    record S3Connector(Connector connector) {
    }

    @Bean
    @ConditionalOnProperty(prefix = "deepstorage.s3", name = "enabled", havingValue = "true")
    S3Connector s3Connector(S3Properties properties) {
        Connector connector = new Connector(TomcatServletWebServerFactory.DEFAULT_PROTOCOL);
        connector.setPort(properties.port());
        // An extra connector gets none of the server.tomcat.* settings the main one does. This is
        // the one that matters: unlimited, so an error answered mid-upload (a bad signature, a bad
        // checksum) reaches the client instead of the connection being reset under it.
        if (connector.getProtocolHandler() instanceof AbstractHttp11Protocol<?> http) {
            http.setMaxSwallowSize(-1);
        }
        log.info("S3 API enabled on port {} for bucket '{}'", properties.port(), properties.bucket());
        return new S3Connector(connector);
    }

    @Bean
    @ConditionalOnProperty(prefix = "deepstorage.s3", name = "enabled", havingValue = "true")
    WebServerFactoryCustomizer<TomcatServletWebServerFactory> s3ConnectorCustomizer(S3Connector s3) {
        return factory -> factory.addAdditionalConnectors(s3.connector());
    }

    @Bean
    @ConditionalOnProperty(prefix = "deepstorage.s3", name = "enabled", havingValue = "true")
    FilterRegistrationBean<S3Gateway> s3Gateway(S3Properties properties, ChunkServiceClient storage, S3Connector s3) {
        S3Gateway gateway = new S3Gateway(properties, storage, () -> s3.connector().getLocalPort(), Clock.systemUTC());
        FilterRegistrationBean<S3Gateway> registration = new FilterRegistrationBean<>(gateway);
        registration.setOrder(Ordered.HIGHEST_PRECEDENCE);
        registration.addUrlPatterns("/*");
        return registration;
    }
}
