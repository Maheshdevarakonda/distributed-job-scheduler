package com.scheduler.worker;

import com.scheduler.model.Job;

@FunctionalInterface
public interface JobHandler {
    String execute(Job job) throws Exception;
}
