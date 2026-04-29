package com.quantstream.consistency;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
public class ConsistencyCheckerApplication {
    public static void main(String[] args) {
        SpringApplication.run(ConsistencyCheckerApplication.class, args);
    }
}
