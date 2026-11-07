package ru.nick.payments.payment.outbox;

import io.micrometer.tracing.Span;
import io.micrometer.tracing.TraceContext;
import io.micrometer.tracing.Tracer;
import io.micrometer.tracing.propagation.Propagator;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Component;

import java.util.HashMap;
import java.util.Map;
import java.util.function.Supplier;

/**
 * Протаскивает трейс через outbox. При записи события сохраняется текущий контекст (W3C traceparent),
 * при отправке публикатор открывает спан-продолжение этого трейса, и KafkaTemplate (observation)
 * кладёт его в заголовки сообщения. Без этого трейс обрывался бы на outbox: публикатор работает
 * в своём потоке, где контекста HTTP-запроса уже нет.
 * <p>
 * Если трейсинг выключен (нет бинов Tracer/Propagator), класс ничего не делает.
 */
@Component
public class OutboxTracing {

    private static final String TRACEPARENT = "traceparent";

    private final ObjectProvider<Tracer> tracer;
    private final ObjectProvider<Propagator> propagator;

    public OutboxTracing(ObjectProvider<Tracer> tracer, ObjectProvider<Propagator> propagator) {
        this.tracer = tracer;
        this.propagator = propagator;
    }

    /** traceparent текущего контекста или null, если трейса нет. */
    public String currentTraceParent() {
        Tracer t = tracer.getIfAvailable();
        Propagator p = propagator.getIfAvailable();
        if (t == null || p == null) {
            return null;
        }
        TraceContext context = t.currentTraceContext().context();
        if (context == null) {
            return null;
        }
        Map<String, String> carrier = new HashMap<>();
        p.inject(context, carrier, Map::put);
        return carrier.get(TRACEPARENT);
    }

    /** Выполняет отправку внутри спана, продолжающего сохранённый трейс. */
    public <T> T inTrace(String traceParent, String spanName, Supplier<T> action) {
        Tracer t = tracer.getIfAvailable();
        Propagator p = propagator.getIfAvailable();
        if (traceParent == null || t == null || p == null) {
            return action.get();
        }
        Span span = p.extract(Map.of(TRACEPARENT, traceParent), Map::get)
                .name(spanName)
                .kind(Span.Kind.PRODUCER)
                .start();
        try (Tracer.SpanInScope ignored = t.withSpan(span)) {
            return action.get();
        } finally {
            span.end();
        }
    }
}
