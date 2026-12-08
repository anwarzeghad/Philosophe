package com.philosophers.philosopher_service.protocol;

import com.philosophers.philosopher_service.dto.FinishedMessage;
import com.philosophers.philosopher_service.dto.RequestMessage;
import com.philosophers.philosopher_service.dto.TokenMessage;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;

// philosophe i : fourchettes i et (i+1) mod N, les demandes sont servies par ordre (ts, id)
@Component
public class ForkProtocol {

    record Request(int id, long ts) implements Comparable<Request> {
        @Override
        public int compareTo(Request o) {
            int c = Long.compare(ts, o.ts);
            return c != 0 ? c : Integer.compare(id, o.id);
        }
    }

    private final int id;
    private final int total;
    private final PeerSender sender;
    private final Executor executor;
    private final long retransmitMs;
    private final long requestTtlMs;

    private final Object lock = new Object();

    private long clock = 0;
    private final boolean[] tokens;
    private final Set<Request> pending = new HashSet<>();
    private final Set<Request> finished = new HashSet<>();
    private final Map<Request, Long> lastSeen = new HashMap<>();
    private Request myRequest;
    private boolean eating;

    @Autowired
    public ForkProtocol(@Value("${philosopher.id:0}") int id,
                        @Value("${philosophers.total:5}") int total,
                        PeerSender sender) {
        this(id, total, sender, daemonPool(), 3000);
    }

    ForkProtocol(int id, int total, PeerSender sender, Executor executor, long retransmitMs) {
        this.id = id;
        this.total = total;
        this.sender = sender;
        this.executor = executor;
        this.retransmitMs = retransmitMs;
        // demande distante sans nouvelles depuis 4 retransmissions -> on l'oublie
        this.requestTtlMs = 4 * retransmitMs;
        this.tokens = new boolean[total];
        this.tokens[id] = true;
    }

    private static Executor daemonPool() {
        return Executors.newCachedThreadPool(r -> {
            Thread t = new Thread(r);
            t.setDaemon(true);
            return t;
        });
    }

    public long nextClock() {
        synchronized (lock) {
            return ++clock;
        }
    }

    public void acquireForks() throws InterruptedException {
        Request req;
        List<Runnable> out = new ArrayList<>();
        synchronized (lock) {
            clock++;
            req = new Request(id, clock);
            myRequest = req;
            pending.add(req);
            trace("DEMANDE fourchettes " + left() + " et " + right() + " (ts=" + req.ts() + ")");
            evaluate(out);
        }
        run(out);
        broadcastRequest(req);

        while (true) {
            synchronized (lock) {
                if (!eating) {
                    lock.wait(retransmitMs);
                }
                if (eating) {
                    return;
                }
                trace("RETRANSMISSION de la demande ts=" + req.ts());
            }
            broadcastRequest(req);
        }
    }

    public void releaseForks() {
        Request done;
        List<Runnable> out = new ArrayList<>();
        synchronized (lock) {
            if (myRequest == null) {
                return;
            }
            eating = false;
            done = myRequest;
            myRequest = null;
            pending.remove(done);
            finished.add(done);
            trace("LIBÈRE fourchettes " + left() + " et " + right());
            evaluate(out);
        }
        run(out);
        FinishedMessage msg = new FinishedMessage(done.id(), done.ts());
        for (int peer = 0; peer < total; peer++) {
            if (peer != id) {
                final int p = peer;
                executor.execute(() -> sender.sendFinished(p, msg));
            }
        }
    }

    public void onRequest(RequestMessage m) {
        if (!validPhilosopher(m.requesterId())) {
            return;
        }
        List<Runnable> out = new ArrayList<>();
        synchronized (lock) {
            clock = Math.max(clock, m.timestamp()) + 1;
            Request r = new Request(m.requesterId(), m.timestamp());
            if (!finished.contains(r) && !isStale(r)) {
                lastSeen.put(r, System.currentTimeMillis());
            }
            if (!finished.contains(r) && !isStale(r) && pending.add(r)) {
                trace("REÇOIT demande de P" + r.id() + " (ts=" + r.ts() + ")");
                pending.removeIf(o -> o.id() == r.id() && o.ts() < r.ts());
            }
            evaluate(out);
        }
        run(out);
    }

    public void onFinished(FinishedMessage m) {
        if (!validPhilosopher(m.requesterId())) {
            return;
        }
        List<Runnable> out = new ArrayList<>();
        synchronized (lock) {
            Request r = new Request(m.requesterId(), m.timestamp());
            pending.removeIf(o -> o.id() == r.id() && o.ts() <= r.ts());
            finished.add(r);
            trace("REÇOIT FINISHED de P" + r.id() + " (ts=" + r.ts() + ")");
            evaluate(out);
        }
        run(out);
    }

    public void onToken(TokenMessage m) {
        if (m.fork() < 0 || m.fork() >= total) {
            return;
        }
        List<Runnable> out = new ArrayList<>();
        synchronized (lock) {
            clock = Math.max(clock, m.timestamp()) + 1;
            tokens[m.fork()] = true;
            trace("REÇOIT jeton F" + m.fork() + " de P" + m.fromId());
            evaluate(out);
        }
        run(out);
    }

    public boolean holdsToken(int fork) {
        synchronized (lock) {
            return tokens[fork];
        }
    }

    public boolean isEating() {
        synchronized (lock) {
            return eating;
        }
    }

    public String describeState() {
        synchronized (lock) {
            StringBuilder sb = new StringBuilder("P" + id + " jetons=");
            for (int f = 0; f < total; f++) {
                if (tokens[f]) sb.append('F').append(f).append(' ');
            }
            sb.append("| ma demande=").append(myRequest == null ? "-" : "ts" + myRequest.ts());
            sb.append(" eating=").append(eating).append(" | pending=");
            pending.stream().sorted().forEach(r -> sb.append("P").append(r.id()).append("@").append(r.ts()).append(' '));
            return sb.toString();
        }
    }

    public int pendingCount() {
        synchronized (lock) {
            return pending.size();
        }
    }

    private void expireSilentRequests() {
        long now = System.currentTimeMillis();
        pending.removeIf(r -> {
            if (r.equals(myRequest)) {
                return false;
            }
            Long seen = lastSeen.get(r);
            boolean expired = seen != null && now - seen > requestTtlMs;
            if (expired) {
                lastSeen.remove(r);
                trace("OUBLIE demande périmée de P" + r.id() + " (ts=" + r.ts() + ")");
            }
            return expired;
        });
    }

    private boolean isStale(Request r) {
        for (Request o : pending) {
            if (o.id() == r.id() && o.ts() > r.ts()) {
                return true;
            }
        }
        for (Request o : finished) {
            if (o.id() == r.id() && o.ts() >= r.ts()) {
                return true;
            }
        }
        return false;
    }

    private boolean validPhilosopher(int p) {
        return p >= 0 && p < total;
    }

    private int left() {
        return id;
    }

    private int right() {
        return (id + 1) % total;
    }

    private boolean needs(int p, int fork) {
        return fork == p || fork == (p + 1) % total;
    }

    private Request bestRequestFor(int fork) {
        Request best = null;
        for (Request r : pending) {
            if (needs(r.id(), fork) && (best == null || r.compareTo(best) < 0)) {
                best = r;
            }
        }
        return best;
    }

    private void evaluate(List<Runnable> out) {
        expireSilentRequests();
        if (eating) {
            return;
        }
        // on cede un jeton a la demande la plus ancienne, meme si on a faim
        if (myRequest != null && tokens[left()] && tokens[right()]) {
            eating = true;
            trace("OBTIENT les deux jetons : peut manger");
            lock.notifyAll();
            return;
        }
        for (int fork = 0; fork < total; fork++) {
            if (!tokens[fork]) {
                continue;
            }
            Request best = bestRequestFor(fork);
            if (best != null && best.id() != id) {
                tokens[fork] = false;
                clock++;
                final long ts = clock;
                final int to = best.id();
                final int f = fork;
                trace("CÈDE jeton F" + f + " à P" + to + " (demande ts=" + best.ts() + ")");
                out.add(() -> sendToken(to, f, ts));
            }
        }
    }

    private void sendToken(int to, int fork, long ts) {
        boolean delivered = sender.sendToken(to, new TokenMessage(fork, id, ts));
        if (!delivered) {
            try {
                Thread.sleep(1000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            List<Runnable> out = new ArrayList<>();
            synchronized (lock) {
                tokens[fork] = true;
                trace("REPREND jeton F" + fork + " (P" + to + " injoignable)");
                evaluate(out);
            }
            run(out);
        }
    }

    private void broadcastRequest(Request req) {
        RequestMessage msg = new RequestMessage(req.id(), req.ts());
        for (int peer = 0; peer < total; peer++) {
            if (peer != id) {
                final int p = peer;
                executor.execute(() -> sender.sendRequest(p, msg));
            }
        }
    }

    private void run(List<Runnable> out) {
        out.forEach(executor::execute);
    }

    private void trace(String message) {
        synchronized (lock) {
            System.out.println("[P" + id + " h=" + clock + "] " + message);
        }
    }
}
