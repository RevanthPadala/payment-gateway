package com.pay.paymentgateway;

import com.pay.paymentgateway.dto.ProviderResponse;
import com.pay.paymentgateway.entity.Payment;
import com.pay.paymentgateway.provider.PaymentProvider;
import com.pay.paymentgateway.service.PaymentRoutingService;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

import java.math.BigDecimal;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@SpringBootTest(properties = {
        // Shorten the OPEN wait from 5s to 500ms so the test runs fast
        "resilience4j.circuitbreaker.instances.primaryProvider.wait-duration-in-open-state=500ms"
})
@Import(TestcontainersConfiguration.class)
class CircuitBreakerIntegrationTest {

    @MockitoBean(name = "primaryProvider")      // replaces the real (random) primary provider
    PaymentProvider primaryProvider;

    @Autowired PaymentRoutingService routingService;
    @Autowired CircuitBreakerRegistry circuitBreakerRegistry;

    private CircuitBreaker breaker;

    @BeforeEach
    void setUp() {
        breaker = circuitBreakerRegistry.circuitBreaker("primaryProvider");
        breaker.reset();                          // every test starts CLOSED with an empty window
    }

    @Test
    void healthyPrimary_isUsed_andBreakerStaysClosed() {
        primarySucceeds();

        for (int i = 0; i < 10; i++) {
            assertThat(routingService.processWithCircuitBreaker(newPayment()).providerName())
                    .isEqualTo("PRIMARY_PROVIDER");
        }
        assertThat(breaker.getState()).isEqualTo(CircuitBreaker.State.CLOSED);
    }

    @Test
    void failingPrimary_fallsBackToSecondary_withoutErrorReachingCaller() {
        primaryFails();

        ProviderResponse response = routingService.processWithCircuitBreaker(newPayment());

        assertThat(response.success()).isTrue();
        assertThat(response.providerName()).isEqualTo("SECONDARY_PROVIDER");
    }

    @Test
    void repeatedFailures_openBreaker_andPrimaryIsNoLongerCalled() {
        primaryFails();

        for (int i = 0; i < 10; i++) {            // fills the 10-call window with failures
            routingService.processWithCircuitBreaker(newPayment());
        }
        assertThat(breaker.getState()).isEqualTo(CircuitBreaker.State.OPEN);

        ProviderResponse response = routingService.processWithCircuitBreaker(newPayment());

        assertThat(response.providerName()).isEqualTo("SECONDARY_PROVIDER");
        verify(primaryProvider, times(10)).processPayment(any());   // 11th call never reached primary
    }

    @Test
    void openBreaker_recovers_whenPrimaryIsHealthyAgain() throws InterruptedException {
        primaryFails();
        for (int i = 0; i < 10; i++) {
            routingService.processWithCircuitBreaker(newPayment());
        }
        assertThat(breaker.getState()).isEqualTo(CircuitBreaker.State.OPEN);

        Thread.sleep(1000);                       // > 500ms wait → moves to HALF_OPEN by itself
        assertThat(breaker.getState()).isEqualTo(CircuitBreaker.State.HALF_OPEN);

        primarySucceeds();                        // the primary provider recovers
        for (int i = 0; i < 3; i++) {             // 3 trial calls allowed in HALF_OPEN
            assertThat(routingService.processWithCircuitBreaker(newPayment()).providerName())
                    .isEqualTo("PRIMARY_PROVIDER");
        }
        assertThat(breaker.getState()).isEqualTo(CircuitBreaker.State.CLOSED);
    }

    // ---- helpers ----

    private void primaryFails() {
        doThrow(new RuntimeException("Primary provider down"))
                .when(primaryProvider).processPayment(any());
    }

    private void primarySucceeds() {
        doAnswer(inv -> {
            Payment p = inv.getArgument(0);
            return new ProviderResponse(true, "PRIMARY_PROVIDER", p.getTransactionId(), "OK");
        }).when(primaryProvider).processPayment(any());
    }

    private Payment newPayment() {
        return new Payment("cb-" + UUID.randomUUID(), "test@example.com",
                new BigDecimal("10.00"), "USD", null);
    }
}