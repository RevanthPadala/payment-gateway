package com.pay.paymentgateway;

import com.pay.paymentgateway.entity.Payment;
import com.pay.paymentgateway.repository.PaymentRepository;
import com.pay.paymentgateway.service.PaymentService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.*;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@Import(TestcontainersConfiguration.class)
class IdempotencyIntegrationTest {

    @Autowired PaymentService paymentService;
    @Autowired PaymentRepository paymentRepository;

    @Test
    void concurrentDuplicateRequests_exactlyOneIsAccepted() throws Exception {
        String txnId = "idem-" + UUID.randomUUID();   // unique per run
        int threads = 100;

        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<PaymentService.InitiationResult>> futures = new ArrayList<>();

        for (int i = 0; i < threads; i++) {
            futures.add(pool.submit(() -> {
                ready.countDown();   // "I'm at the starting line"
                start.await();       // wait for the starting gun
                return paymentService.initiatePayment(
                        new Payment(txnId, "test@example.com",
                                new BigDecimal("49.99"), "USD", null));
            }));
        }

        ready.await();       // all 100 threads are waiting
        start.countDown();   // release them at the same instant

        int accepted = 0, duplicates = 0, errors = 0;
        for (Future<PaymentService.InitiationResult> f : futures) {
            try {
                if (f.get(30, TimeUnit.SECONDS).isNew()) accepted++;
                else duplicates++;
            } catch (ExecutionException e) {
                errors++;
            }
        }
        pool.shutdown();

        assertThat(errors).as("no request should fail").isZero();
        assertThat(accepted).as("exactly one request wins").isEqualTo(1);
        assertThat(duplicates).isEqualTo(threads - 1);
        assertThat(paymentRepository.countByTransactionId(txnId)).isEqualTo(1);
    }
}