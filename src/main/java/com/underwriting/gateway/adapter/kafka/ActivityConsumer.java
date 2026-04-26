package com.underwriting.gateway.adapter.kafka;

import com.underwriting.gateway.adapter.rest.NotificationController;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
@Slf4j
public class ActivityConsumer {

    private final NotificationController notificationController;

    @KafkaListener(topics = "aus.submission.completed", groupId = "gateway-group")
    public void onAusCompletion(String message) {
        log.info("Received AUS completion event for notification: {}", message);
        notificationController.broadcast("AUS Result Ready: " + message);
    }

    @KafkaListener(topics = "stipulation.updated", groupId = "gateway-group")
    public void onStipulationUpdate(String message) {
        log.info("Received Stipulation update event for notification: {}", message);
        notificationController.broadcast("Stipulation Updated: " + message);
    }

    @KafkaListener(topics = "credit.evaluation.completed", groupId = "gateway-group")
    public void onCreditCompletion(String message) {
        log.info("Received Credit completion event for notification: {}", message);
        notificationController.broadcast("Credit Score Ready: " + message);
    }
}
