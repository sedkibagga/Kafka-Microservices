package com.lab.notification.config;

import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.info.Contact;
import io.swagger.v3.oas.models.info.Info;
import io.swagger.v3.oas.models.info.License;
import io.swagger.v3.oas.models.servers.Server;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.List;

@Configuration
public class OpenAPIConfig {

    @Bean
    public OpenAPI notificationServiceAPI() {
        Server server = new Server();
        server.setUrl("http://localhost:8083");
        server.setDescription("Notification Service URL");

        Contact contact = new Contact();
        contact.setEmail("lab@example.com");
        contact.setName("Lab Team");

        License license = new License()
                .name("Apache 2.0")
                .url("https://www.apache.org/licenses/LICENSE-2.0.html");

        Info info = new Info()
                .title("Notification Service API")
                .version("1.0.0")
                .contact(contact)
                .description("Kafka Consumer Service for Notifications - Kafka Microservices Lab")
                .license(license);

        return new OpenAPI()
                .info(info)
                .servers(List.of(server));
    }
}

