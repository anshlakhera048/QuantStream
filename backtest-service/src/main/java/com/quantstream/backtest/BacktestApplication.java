package com.quantstream.backtest;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableAsync;

@SpringBootApplication
@EnableAsync
public class BacktestApplication {

    public static void main(String[] args) {
        SpringApplication.run(BacktestApplication.class, args);
    }
}
