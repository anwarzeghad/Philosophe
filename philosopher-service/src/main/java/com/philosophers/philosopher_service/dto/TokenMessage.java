package com.philosophers.philosopher_service.dto;

public record TokenMessage(int fork, int fromId, long timestamp) {}
