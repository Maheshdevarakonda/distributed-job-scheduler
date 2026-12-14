package com.scheduler.worker;

import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@Component
public class JobHandlerRegistry {

    private final Map<String, JobHandler> handlers = new ConcurrentHashMap<>();

    public JobHandlerRegistry() {
        register("echo", job -> "echo:" + job.payload());
        register("fail", job -> {
            throw new RuntimeException("Intentional failure: " + job.payload());
        });
        register("sleep", job -> {
            long ms = Long.parseLong(job.payload().trim());
            Thread.sleep(ms);
            return "slept:" + ms;
        });
    }

    public void register(String type, JobHandler handler) {
        handlers.put(type, handler);
    }

    public JobHandler getRequired(String type) {
        JobHandler handler = handlers.get(type);
        if (handler == null) {
            throw new IllegalArgumentException("No handler registered for job type: " + type);
        }
        return handler;
    }
}
