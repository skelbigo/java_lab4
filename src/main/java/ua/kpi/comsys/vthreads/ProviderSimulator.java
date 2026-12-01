package ua.kpi.comsys.vthreads;

import java.math.BigDecimal;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;
import java.util.random.RandomGenerator;

@FunctionalInterface
interface ProviderSimulator {
    ProviderSimulator RANDOM = (provider, query) -> simulate(provider, query, ThreadLocalRandom.current());

    Call plan(Provider provider, SearchQuery query);

    static Call simulate(Provider provider, SearchQuery query, RandomGenerator random) {
        int delayMs = random.nextInt(200, 801);
        boolean timeout = random.nextInt(100) < 15;
        BigDecimal price = BigDecimal.valueOf(random.nextInt(5_000, 250_001), 2);
        double rating = random.nextInt(10, 51) / 10.0;
        String details = "%s %s → %s, %s".formatted(provider.service, query.origin(), query.destination(), query.date());
        return new Call(delayMs, timeout, new TravelOffer(provider.displayName, price, rating, details));
    }

    enum Provider {
        SKYSCANNER("SkyScanner", "Flight"),
        BOOKING("Booking", "Hotel"),
        EXPEDIA("Expedia", "Flight + hotel");

        private final String displayName;
        private final String service;

        Provider(String displayName, String service) {
            this.displayName = displayName;
            this.service = service;
        }
    }

    record Call(int delayMs, boolean timeout, TravelOffer offer) {
        List<TravelOffer> await() throws InterruptedException {
            Thread.sleep(delayMs);
            return complete();
        }

        List<TravelOffer> complete() {
            if (timeout) {
                throw new ProviderTimeoutException();
            }
            return List.of(offer);
        }
    }

    final class ProviderTimeoutException extends RuntimeException {
        private static final long serialVersionUID = 1L;

        ProviderTimeoutException() {
            super("Provider timeout");
        }
    }
}
