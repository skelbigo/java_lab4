package ua.kpi.comsys.vthreads;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.SplittableRandom;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import ua.kpi.comsys.vthreads.ProviderSimulator.Call;
import ua.kpi.comsys.vthreads.ProviderSimulator.Provider;

@Timeout(5)
class FlightHotelAggregatorTest {
    private static final String TRACE_PREFIX = "TRACE-FLIGHT-";
    private static final List<String> PROVIDER_NAMES = List.of("SkyScanner", "Booking", "Expedia");

    @ParameterizedTest
    @EnumSource(Model.class)
    void rejectsInvalidInputBeforeCallingProviders(Model model) throws Exception {
        LocalDate today = LocalDate.now();
        LocalDate tomorrow = today.plusDays(1);
        List<SearchQuery> invalid = List.of(
                new SearchQuery(null, "LHR", tomorrow),
                new SearchQuery("", "LHR", tomorrow),
                new SearchQuery("kbp", "LHR", tomorrow),
                new SearchQuery("KBP ", "LHR", tomorrow),
                new SearchQuery("KB", "LHR", tomorrow),
                new SearchQuery("KB1", "LHR", tomorrow),
                new SearchQuery("КВР", "LHR", tomorrow),
                new SearchQuery("KBP", null, tomorrow),
                new SearchQuery("KBP", "lhR", tomorrow),
                new SearchQuery("KBP", "LH1", tomorrow),
                new SearchQuery("KBP", "KBP", tomorrow),
                new SearchQuery("KBP", "LHR", null),
                new SearchQuery("KBP", "LHR", today.minusDays(1)),
                new SearchQuery("KBP", "LHR", today),
                new SearchQuery("KBP", "LHR", today.plusYears(1).plusDays(1))
        );

        try (var service = open(model, (provider, query) -> {
            throw new AssertionError("Invalid input reached a provider");
        })) {
            assertThrows(IllegalArgumentException.class, () -> service.aggregator().aggregateOffers(null));
            for (SearchQuery query : invalid) {
                assertThrows(IllegalArgumentException.class, () -> service.aggregator().aggregateOffers(query),
                        query.toString());
            }
        }
    }

    @ParameterizedTest
    @EnumSource(Model.class)
    void returnsAllOffersAndAcceptsValidDateBoundaries(Model model) throws Exception {
        LocalDate today = LocalDate.now();
        var firstQuery = new SearchQuery("KBP", "LHR", today.plusDays(1));
        var lastQuery = new SearchQuery("JFK", "CDG", today.plusYears(1));

        try (var service = open(model, scripted(5, EnumSet.noneOf(Provider.class)))) {
            AggregatedResult first = service.aggregator().aggregateOffers(firstQuery);
            AggregatedResult last = service.aggregator().aggregateOffers(lastQuery);
            assertAll(
                    () -> assertSame(firstQuery, first.query()),
                    () -> assertSame(lastQuery, last.query()),
                    () -> assertEquals(PROVIDER_NAMES, providerNames(first)),
                    () -> assertEquals(PROVIDER_NAMES, providerNames(last)),
                    () -> assertTraceId(first.traceId()),
                    () -> assertTraceId(last.traceId()),
                    () -> assertNotEquals(first.traceId(), last.traceId()),
                    () -> assertTrue(first.executionTimeMs() >= 0),
                    () -> assertThrows(UnsupportedOperationException.class, first.offers()::clear)
            );
        }
    }

    @ParameterizedTest
    @EnumSource(Model.class)
    void retainsSuccessesWhenOneProviderTimesOut(Model model) throws Exception {
        try (var service = open(model, scripted(10, EnumSet.of(Provider.BOOKING)))) {
            AggregatedResult result = service.aggregator().aggregateOffers(query());
            assertEquals(List.of("SkyScanner", "Expedia"), providerNames(result));
        }
    }

    @ParameterizedTest
    @EnumSource(Model.class)
    void returnsEmptyOffersWhenAllProvidersTimeOut(Model model) throws Exception {
        try (var service = open(model, scripted(10, EnumSet.allOf(Provider.class)))) {
            SearchQuery query = query();
            AggregatedResult result = service.aggregator().aggregateOffers(query);
            assertSame(query, result.query());
            assertTraceId(result.traceId());
            assertTrue(result.offers().isEmpty());
        }
    }

    @ParameterizedTest
    @EnumSource(Model.class)
    void preservesCallerInterruptAndCanServeTheNextRequest(Model model) throws Exception {
        try (var service = open(model, scripted(50, EnumSet.noneOf(Provider.class)));
             var clients = Executors.newVirtualThreadPerTaskExecutor()) {
            clients.submit(() -> {
                Thread.currentThread().interrupt();
                try {
                    var failure = assertThrows(IllegalStateException.class,
                            () -> service.aggregator().aggregateOffers(query()));
                    assertInstanceOf(InterruptedException.class, failure.getCause());
                    assertTrue(Thread.currentThread().isInterrupted());
                } finally {
                    Thread.interrupted();
                }
            }).get(2, TimeUnit.SECONDS);

            assertEquals(PROVIDER_NAMES, providerNames(service.aggregator().aggregateOffers(query())));
        }
    }

    @ParameterizedTest
    @EnumSource(Model.class)
    void keepsConcurrentRequestsIndependent(Model model) throws Exception {
        try (var service = open(model, scripted(2, EnumSet.noneOf(Provider.class)));
             var clients = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Callable<AggregatedResult>> requests = new ArrayList<>();
            LocalDate firstDate = LocalDate.now().plusDays(1);
            for (int i = 0; i < 24; i++) {
                var query = new SearchQuery("KBP", "LHR", firstDate.plusDays(i));
                requests.add(() -> service.aggregator().aggregateOffers(query));
            }
            var results = clients.invokeAll(requests);
            for (int i = 0; i < results.size(); i++) {
                AggregatedResult result = results.get(i).get();
                assertEquals(firstDate.plusDays(i), result.query().date());
                assertEquals(PROVIDER_NAMES, providerNames(result));
                for (TravelOffer offer : result.offers()) {
                    assertTrue(offer.details().contains(result.query().date().toString()));
                }
            }
        }
    }

    @Test
    void supportsCancellationOfAsyncResult() throws Exception {
        try (var service = new CompletableFutureFlightHotelAggregator(scripted(200, EnumSet.of(Provider.BOOKING)))) {
            var cancelled = service.aggregateOffersAsync(query());
            assertFalse(cancelled.isDone());
            assertTrue(cancelled.cancel(false));
            assertTrue(cancelled.isCancelled());
            var completed = service.aggregateOffersAsync(query()).get(2, TimeUnit.SECONDS);
            assertEquals(List.of("SkyScanner", "Expedia"), providerNames(completed));
        }
    }

    @Test
    void simulatorGeneratesValidDelaysPricesRatingsAndTimeouts() {
        SplittableRandom random = new SplittableRandom(9);
        SearchQuery query = query();
        int timeouts = 0;
        for (int i = 0; i < 1_000; i++) {
            for (Provider provider : Provider.values()) {
                Call call = ProviderSimulator.simulate(provider, query, random);
                assertTrue(call.delayMs() >= 200 && call.delayMs() <= 800);
                assertTrue(call.offer().price().compareTo(new BigDecimal("50.00")) >= 0);
                assertTrue(call.offer().price().compareTo(new BigDecimal("2500.00")) <= 0);
                assertEquals(2, call.offer().price().scale());
                assertTrue(call.offer().rating() >= 1.0 && call.offer().rating() <= 5.0);
                if (call.timeout()) {
                    timeouts++;
                    var failure = assertThrows(RuntimeException.class, call::complete);
                    assertEquals("Provider timeout", failure.getMessage());
                }
            }
        }
        assertTrue(timeouts >= 360 && timeouts <= 540, "Unexpected timeout ratio for the fixed seed");
    }

    @Test
    void computesNearestRankPercentilesInMilliseconds() {
        long[] sortedNanos = {1_000_000L, 2_500_000L, 3_000_000L, 80_000_000L};
        assertAll(
                () -> assertEquals(2.5, PerformanceBenchmarkMain.percentileMillis(sortedNanos, 0.50)),
                () -> assertEquals(80.0, PerformanceBenchmarkMain.percentileMillis(sortedNanos, 0.95)),
                () -> assertEquals(80.0, PerformanceBenchmarkMain.percentileMillis(sortedNanos, 0.99))
        );
    }

    private static void assertTraceId(String traceId) {
        assertTrue(traceId.startsWith(TRACE_PREFIX));
        String suffix = traceId.substring(TRACE_PREFIX.length());
        assertEquals(suffix, UUID.fromString(suffix).toString());
    }

    private static List<String> providerNames(AggregatedResult result) {
        return result.offers().stream().map(TravelOffer::providerName).toList();
    }

    private static SearchQuery query() {
        return new SearchQuery("KBP", "LHR", LocalDate.now().plusDays(3));
    }

    private static ProviderSimulator scripted(int delayMs, EnumSet<Provider> timeouts) {
        return (provider, query) -> {
            String name = PROVIDER_NAMES.get(provider.ordinal());
            var offer = new TravelOffer(name, new BigDecimal("99.99"), 4.5, query.date().toString());
            return new Call(delayMs, timeouts.contains(provider), offer);
        };
    }

    private static Service open(Model model, ProviderSimulator simulator) {
        return switch (model) {
            case THREAD_POOL -> {
                var aggregator = new ThreadPoolFlightHotelAggregator(3, simulator);
                yield new Service(aggregator, aggregator);
            }
            case COMPLETABLE_FUTURE -> {
                var aggregator = new CompletableFutureFlightHotelAggregator(simulator);
                yield new Service(aggregator, aggregator);
            }
            case VIRTUAL_THREADS -> {
                var aggregator = new VirtualThreadFlightHotelAggregator(simulator);
                yield new Service(aggregator, aggregator);
            }
        };
    }

    private enum Model {
        THREAD_POOL, COMPLETABLE_FUTURE, VIRTUAL_THREADS
    }

    private record Service(FlightHotelAggregator aggregator, AutoCloseable resource) implements AutoCloseable {
        @Override
        public void close() throws Exception {
            resource.close();
        }
    }
}
