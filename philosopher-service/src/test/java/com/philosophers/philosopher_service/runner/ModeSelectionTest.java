package com.philosophers.philosopher_service.runner;

import com.philosophers.philosopher_service.events.EventPublisher;
import com.philosophers.philosopher_service.protocol.ForkProtocol;
import com.philosophers.philosopher_service.protocol.ZookeeperForkLock;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.api.Test;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.web.client.RestTemplate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

class ModeSelectionTest {

    private final ApplicationContextRunner context = new ApplicationContextRunner()
            .withBean(RestTemplate.class, () -> mock(RestTemplate.class))
            .withBean(EventPublisher.class, () -> mock(EventPublisher.class))
            .withBean(ForkProtocol.class, () -> mock(ForkProtocol.class))
            .withBean(ZookeeperForkLock.class, () -> mock(ZookeeperForkLock.class))
            .withUserConfiguration(SpoiledPhilosopherRunner.class, NaivePhilosopherRunner.class,
                    PhilosopherRunner.class, DistributedPhilosopherRunner.class, ZookeeperPhilosopherRunner.class);

    @ParameterizedTest
    @CsvSource({
            "spoiled, SpoiledPhilosopherRunner",
            "naive, NaivePhilosopherRunner",
            "unsafe, PhilosopherRunner",
            "supervisor, PhilosopherRunner",
            "distributed, DistributedPhilosopherRunner",
            "zookeeper, ZookeeperPhilosopherRunner"
    })
    void eachMode_startsExactlyOnePhilosopher(String mode, String expectedRunner) {
        context.withPropertyValues("philosopher.mode=" + mode).run(ctx -> {
            assertThat(ctx.getBeansOfType(CommandLineRunner.class)).hasSize(1);
            assertThat(ctx.getBeansOfType(CommandLineRunner.class).values().iterator().next().getClass().getSimpleName())
                    .isEqualTo(expectedRunner);
        });
    }

    @Test
    void noMode_defaultsToDistributed() {
        context.run(ctx -> assertThat(ctx).hasSingleBean(DistributedPhilosopherRunner.class));
    }

    @Test
    void modeNone_startsNoPhilosopher() {
        context.withPropertyValues("philosopher.mode=none")
                .run(ctx -> assertThat(ctx.getBeansOfType(CommandLineRunner.class)).isEmpty());
    }
}
