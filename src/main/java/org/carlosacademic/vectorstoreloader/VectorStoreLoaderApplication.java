package org.carlosacademic.vectorstoreloader;

import org.slf4j.Logger;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.cloud.function.context.FunctionCatalog;
import org.springframework.context.annotation.Bean;

@SpringBootApplication
public class VectorStoreLoaderApplication {

    private final Logger LOGGER = org.slf4j.LoggerFactory.getLogger(VectorStoreLoaderApplication.class);

    public static void main(String[] args) {
        SpringApplication.run(VectorStoreLoaderApplication.class, args);
    }

    @Bean
    public ApplicationRunner go(FunctionCatalog functionCatalog){
        Runnable composedFunction = functionCatalog.lookup(null);
        LOGGER.info("Starting the composed function");
        return args -> composedFunction.run();
    }

}
