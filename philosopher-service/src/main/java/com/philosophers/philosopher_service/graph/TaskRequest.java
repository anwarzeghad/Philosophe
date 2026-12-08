package com.philosophers.philosopher_service.graph;

public record TaskRequest(int taskId, int nodes, int[] edges) {}
