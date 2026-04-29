package com.quantstream.validation.controller;

import com.quantstream.validation.model.ValidationResult;
import com.quantstream.validation.service.ConsistencyValidator;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/validation")
public class ValidationController {

    private final ConsistencyValidator validator;

    public ValidationController(ConsistencyValidator validator) {
        this.validator = validator;
    }

    @GetMapping("/results")
    public ResponseEntity<List<ValidationResult>> getResults() {
        return ResponseEntity.ok(validator.getRecentResults());
    }

    @GetMapping("/trigger")
    public ResponseEntity<Map<String, String>> triggerValidation() {
        validator.validate();
        return ResponseEntity.ok(Map.of("status", "triggered"));
    }
}
