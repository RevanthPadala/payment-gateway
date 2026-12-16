package com.pay.paymentgateway.service;

import com.pay.paymentgateway.entity.OutboxEvent;
import com.pay.paymentgateway.entity.OutboxStatus;
import com.pay.paymentgateway.repository.OutboxRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;

import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

class OutboxPollerTest {

    @SuppressWarnings("unchecked")
    private final KafkaTemplate<String, String> kafkaTemplate = mock(KafkaTemplate.class);
    private final OutboxRepository outboxRepository = mock(OutboxRepository.class);
    private final OutboxPoller poller = new OutboxPoller(kafkaTemplate, outboxRepository);

    private OutboxEvent event;

    @BeforeEach
    void setUp() {
        event = new OutboxEvent("txn-1", "{\"transactionId\":\"txn-1\"}", "payments", OutboxStatus.PROCESSING);
        when(outboxRepository.claimPendingEvents()).thenReturn(1);
        when(outboxRepository.findAllByStatus(OutboxStatus.PROCESSING)).thenReturn(List.of(event));
    }

    @Test
    void successfulSend_marksEventSent() {
        when(kafkaTemplate.send(anyString(), anyString(), anyString()))
                .thenReturn(CompletableFuture.completedFuture(null));

        poller.outboxScheduler();

        assertThat(event.getStatus()).isEqualTo(OutboxStatus.SENT);
    }

    @Test
    void brokerRejectsMessage_eventIsNotMarkedSent_andWillBeRetried() {
        // send() returns normally, but the delivery fails later -- exactly what a real broker outage looks like
        when(kafkaTemplate.send(anyString(), anyString(), anyString()))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("Broker unavailable")));

        poller.outboxScheduler();

        assertThat(event.getStatus()).isEqualTo(OutboxStatus.PENDING);
        assertThat(event.getRetryCount()).isEqualTo(1);
    }

    @Test
    void thirdFailedDelivery_marksEventFailed() {
        event.incrementRetryCount();
        event.incrementRetryCount();   // already failed twice before
        when(kafkaTemplate.send(anyString(), anyString(), anyString()))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("Broker unavailable")));

        poller.outboxScheduler();

        assertThat(event.getStatus()).isEqualTo(OutboxStatus.FAILED);
    }
}