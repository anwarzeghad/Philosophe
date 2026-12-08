package com.philosophers.philosopher_service.graph;

public record TaskResult(int taskId, int[] out, int[] in) {}
