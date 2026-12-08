package com.philosophers.philosopher_service.protocol;

import org.springframework.core.env.Environment;
import org.springframework.stereotype.Component;

@Component
public class PeerUrls {

    private final String template;
    private final int basePort;

    public PeerUrls(Environment env) {
        this.template = env.getProperty("philosophers.peer-url-template", "http://localhost:{port}");
        this.basePort = env.getProperty("philosophers.base-port", Integer.class, 9000);
    }

    public String of(int peerId) {
        return template.replace("{id}", String.valueOf(peerId))
                .replace("{port}", String.valueOf(basePort + peerId));
    }
}
