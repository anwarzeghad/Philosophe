package com.philosophers.philosopher_service.graph;

public interface WorkerClient {

    TaskResult execute(int workerId, TaskRequest task);
}
