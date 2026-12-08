package com.philosophers.philosopher_service.graph;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

@Component
public class GraphMaster {

    public record Report(int[] out, int[] in, int tasks, int retries, int localTasks, List<Integer> deadWorkers) {
        public long degree(int node) {
            return (long) out[node] + in[node];
        }
    }

    private final WorkerClient client;
    private final int maxFailures;

    @Autowired
    public GraphMaster(WorkerClient client, @Value("${graph.max-failures:2}") int maxFailures) {
        this.client = client;
        this.maxFailures = maxFailures;
    }

    public Report compute(int nodes, int[] edges, List<Integer> workers, int chunks) throws InterruptedException {
        List<TaskRequest> tasks = partition(nodes, edges, chunks);

        BlockingQueue<TaskRequest> queue = new LinkedBlockingQueue<>(tasks);
        ConcurrentMap<Integer, TaskResult> results = new ConcurrentHashMap<>();
        AtomicInteger remaining = new AtomicInteger(tasks.size());
        AtomicInteger retries = new AtomicInteger();
        Set<Integer> dead = ConcurrentHashMap.newKeySet();

        List<Thread> threads = new ArrayList<>();
        for (int worker : workers) {
            Thread t = new Thread(() -> serve(worker, queue, results, remaining, retries, dead));
            t.setDaemon(true);
            threads.add(t);
            t.start();
        }
        for (Thread t : threads) {
            t.join();
        }

        // si plus aucun worker ne repond, le master finit les taches lui-meme
        int local = 0;
        for (TaskRequest task : tasks) {
            if (!results.containsKey(task.taskId())) {
                results.put(task.taskId(), DegreeComputation.compute(task.taskId(), nodes, task.edges()));
                local++;
            }
        }

        int[] out = new int[nodes];
        int[] in = new int[nodes];
        for (TaskRequest task : tasks) {
            TaskResult r = results.get(task.taskId());
            for (int v = 0; v < nodes; v++) {
                out[v] += r.out()[v];
                in[v] += r.in()[v];
            }
        }
        return new Report(out, in, tasks.size(), retries.get(), local, new ArrayList<>(dead));
    }

    static List<TaskRequest> partition(int nodes, int[] edges, int chunks) {
        int edgeCount = edges.length / 2;
        int count = Math.max(1, Math.min(chunks, Math.max(1, edgeCount)));
        int size = (edgeCount + count - 1) / count;
        List<TaskRequest> tasks = new ArrayList<>();
        for (int id = 0; id < count; id++) {
            int from = Math.min(edgeCount, id * size);
            int to = Math.min(edgeCount, (id + 1) * size);
            tasks.add(new TaskRequest(id, nodes, Arrays.copyOfRange(edges, 2 * from, 2 * to)));
        }
        return tasks;
    }

    private void serve(int worker, BlockingQueue<TaskRequest> queue, ConcurrentMap<Integer, TaskResult> results,
                       AtomicInteger remaining, AtomicInteger retries, Set<Integer> dead) {
        int failuresInARow = 0;
        try {
            while (remaining.get() > 0) {
                TaskRequest task = queue.poll(50, TimeUnit.MILLISECONDS);
                if (task == null) {
                    continue;
                }
                try {
                    TaskResult result = client.execute(worker, task);
                    failuresInARow = 0;
                    // un seul resultat garde par tache, pas de double comptage
                    if (results.putIfAbsent(task.taskId(), result) == null) {
                        remaining.decrementAndGet();
                    }
                } catch (RuntimeException e) {
                    retries.incrementAndGet();
                    queue.add(task);
                    if (++failuresInARow >= maxFailures) {
                        dead.add(worker);
                        return;
                    }
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
