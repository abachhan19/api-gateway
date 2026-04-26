package com.underwriting.gateway.adapter.rest;

import lombok.extern.slf4j.Slf4j;
import org.springframework.http.MediaType;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Sinks;

@RestController
@RequestMapping("/api/v1/notifications")
@Slf4j
public class NotificationController {

    private final Sinks.Many<ServerSentEvent<String>> sink;

    public NotificationController() {
        this.sink = Sinks.many().multicast().directBestEffort();
    }

    @GetMapping(path = "/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<ServerSentEvent<String>> stream() {
        log.info("Client connected to notification stream");
        return sink.asFlux();
    }

    public void broadcast(String message) {
        log.info("Broadcasting notification: {}", message);
        sink.tryEmitNext(ServerSentEvent.builder(message).build());
    }
}
