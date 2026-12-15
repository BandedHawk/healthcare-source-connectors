/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.landing.web;

import com.nimbusds.jose.util.JSONObjectUtils;
import com.sdh.healthcare.connector.core.accounting.AccountingDeclared;
import com.sdh.healthcare.connector.core.landing.RecordRef;
import com.sdh.healthcare.connector.core.telemetry.Attr;
import com.sdh.healthcare.connector.core.telemetry.Fields;
import com.sdh.healthcare.connector.core.telemetry.Telemetry;
import com.sdh.healthcare.connector.landing.config.HttpSettings;
import com.sdh.healthcare.connector.landing.config.LandingProperties;
import com.sdh.healthcare.connector.landing.intake.PushService;
import com.sdh.healthcare.connector.landing.runtime.LandingRuntime;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.text.ParseException;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.function.BooleanSupplier;
import java.util.regex.Pattern;
import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication;
import org.springframework.http.CacheControl;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * The HTTP push endpoint (design §5.3.15): {@code POST
 * /intakes/<intake>/items}, behind Spring Security.
 * <p>
 * The body is read from the request's own stream, straight into landing's
 * encrypted chunks: never whole into memory and never to a temporary file.
 * That is why this is a plain Spring MVC endpoint and not Camel's
 * platform-http, which reads the whole body before its route runs. Form
 * and multipart bodies are refused, since the server would parse those.
 * <p>
 * Answers:
 * <ul>
 *   <li>{@code 202} with the receipt, once the item is committed; the same
 *       receipt again for a repeated {@code Idempotency-Key};</li>
 *   <li>{@code 400} for a malformed key, or a body that broke off or
 *       didn't match its {@code Content-Length};</li>
 *   <li>{@code 404} for another intake's path;</li>
 *   <li>{@code 413} for a body over {@code max-item-bytes};</li>
 *   <li>{@code 415} for a form or multipart body;</li>
 *   <li>{@code 429} with {@code Retry-After} for a sender past
 *       {@code pushes-per-minute} (NETWORK.md §9);</li>
 *   <li>{@code 503} with {@code Retry-After} while another push holds the
 *       intake past {@code max-wait}, storage or the broker is down, or
 *       the intake is paused (CONTROL-API-DESIGN.md §9).</li>
 * </ul>
 * Answers are never cached, request headers are never echoed, and nothing
 * about a push's content or sender is logged.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
@RestController
@ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.SERVLET)
public class PushController
{

    /** The header carrying the sender's key for a push. */
    public static final String IDEMPOTENCY_KEY = "Idempotency-Key";

    /**
     * The header carrying the producer's own reference for a push, sent
     * back in its receipt and result (design §5.3.8).
     */
    public static final String CORRELATION_ID = "X-Correlation-Id";

    /**
     * The header naming what a push replaces: an earlier item, by its item
     * ID, or the earlier document its one document replaces, as
     * {@code <itemId>:<seq>} (STAGES.md §15.9). It is recorded as a link
     * only: both are kept in full.
     */
    public static final String REPLACES = "Replaces";

    /**
     * The header naming the producer's batch a push belongs to
     * (docs/PIPELINE-ACCOUNTING.md §14): a plain token, never made from
     * patient details.
     */
    public static final String BATCH = "SDH-Batch";

    /** The header carrying the documents a push holds, if known. */
    public static final String DOCUMENT_COUNT = "SDH-Document-Count";

    /** A whole number of documents or requests. */
    private static final Pattern WHOLE = Pattern.compile("[0-9]{1,15}");

    /** What an intake's name may hold, so its path needs no escaping. */
    private static final Pattern INTAKE_NAME =
            Pattern.compile("[A-Za-z0-9][A-Za-z0-9._-]{0,63}");

    /** What an idempotency key may hold: 1 to 255 visible ASCII characters. */
    private static final Pattern KEY = Pattern.compile("[\\x21-\\x7e]{1,255}");

    /** The intake's name. */
    private final String intake;

    /** Lands the pushes. */
    private final PushService service;

    /** Whether the intake is paused, when pushes are refused. */
    private final BooleanSupplier paused;

    /** The {@code Retry-After} sent with a 503, in seconds. */
    private final long retryAfterSeconds;

    /** Each sender's pushes a minute. */
    private final PushRateLimit rateLimit;

    /**
     * Creates the endpoint.
     *
     * @param properties the node's settings
     * @param settings   the endpoint's settings
     * @param runtime    the runtime, holding the push service
     */
    public PushController(LandingProperties properties, HttpSettings settings,
            LandingRuntime runtime)
    {
        this.intake = properties.landing().intake();
        this.service = runtime.pushService();
        this.paused = runtime::paused;
        this.retryAfterSeconds = settings.retryAfter().toSeconds();
        this.rateLimit = new PushRateLimit(settings.pushesPerMinute(),
                System::nanoTime);
    }

    /**
     * The endpoint's path for an intake.
     *
     * @param intake the intake's name
     * @return {@code /intakes/<intake>/items}
     * @throws IllegalArgumentException if the name has characters a path
     *                                  would need to escape
     */
    public static String path(String intake)
    {
        if (intake == null || !INTAKE_NAME.matcher(intake).matches())
        {
            throw new IllegalArgumentException("sdh.landing.intake must be"
                    + " letters, digits, '.', '_' or '-' on an http intake,"
                    + " at most 64, starting with a letter or digit");
        }
        return "/intakes/" + intake + "/items";
    }

    /**
     * The path that closes a producer's batch at an intake, as a pattern.
     *
     * @param intake the intake's name
     * @return {@code /intakes/<intake>/batches/*}{@code /close}
     */
    public static String closePath(String intake)
    {
        return path(intake).replace("/items", "/batches/*/close");
    }

    /**
     * Lands a push.
     *
     * @param name    the intake named in the path
     * @param request the request, whose body is read as a stream
     * @return the answer
     * @throws IOException if the body can't be opened
     */
    @PostMapping("/intakes/{intake}/items")
    public ResponseEntity<String> push(@PathVariable("intake") String name,
            HttpServletRequest request) throws IOException
    {
        if (!intake.equals(name))
        {
            return answer(HttpStatus.NOT_FOUND, null);
        }
        String sender = sender(
                SecurityContextHolder.getContext().getAuthentication());
        if (sender == null)
        {
            return answer(HttpStatus.FORBIDDEN, null);
        }
        PushRateLimit.Verdict limit = rateLimit.take(sender);
        if (limit != PushRateLimit.Verdict.ALLOWED)
        {
            return limited(sender,
                    limit == PushRateLimit.Verdict.LIMITED_FIRST);
        }
        if (paused.getAsBoolean())
        {
            return unavailable();
        }
        String type = request.getContentType() == null ? ""
                : request.getContentType().toLowerCase(Locale.ROOT);
        if (type.startsWith("application/x-www-form-urlencoded")
                || type.startsWith("multipart/"))
        {
            return answer(HttpStatus.UNSUPPORTED_MEDIA_TYPE, null);
        }
        String key = request.getHeader(IDEMPOTENCY_KEY);
        String correlationId = request.getHeader(CORRELATION_ID);
        if ((key != null && !KEY.matcher(key).matches())
                || (correlationId != null
                        && !KEY.matcher(correlationId).matches()))
        {
            return answer(HttpStatus.BAD_REQUEST, null);
        }
        UUID replaces = null;
        RecordRef replacesRecord = null;
        if (request.getHeader(REPLACES) != null)
        {
            String given = request.getHeader(REPLACES).trim();
            replacesRecord = RecordRef.parse(given).orElse(null);
            try
            {
                replaces = replacesRecord != null ? null
                        : UUID.fromString(given);
            }
            catch (IllegalArgumentException notAnId)
            {
                return answer(HttpStatus.BAD_REQUEST, null);
            }
        }
        String batch = request.getHeader(BATCH);
        String documentCount = request.getHeader(DOCUMENT_COUNT);
        if ((batch != null && !AccountingDeclared.BATCH_ID.matcher(batch)
                .matches())
                || (documentCount != null
                        && !WHOLE.matcher(documentCount).matches())
                || (documentCount != null && batch == null))
        {
            return answer(HttpStatus.BAD_REQUEST, null);
        }
        PushService.Result result = service.receive(new PushService.Push(
                sender, key, request.getContentLengthLong(), correlationId,
                replaces, replacesRecord), request.getInputStream());
        if (batch != null && (result.status() == PushService.Status.LANDED
                || result.status() == PushService.Status.REPLAYED))
        {
            service.declared(batch, result.receipt().itemId(),
                    documentCount == null ? null
                            : Long.valueOf(documentCount));
        }
        return switch (result.status())
        {
            case LANDED, REPLAYED -> answer(HttpStatus.ACCEPTED,
                    result.receipt().toJson());
            case TOO_LARGE -> answer(HttpStatus.CONTENT_TOO_LARGE, null);
            case BROKEN -> answer(HttpStatus.BAD_REQUEST, null);
            case UNKNOWN_REPLACES -> answer(HttpStatus.BAD_REQUEST,
                    "{\"error\":\"unknown-replaces\"}");
            case BUSY, UNAVAILABLE -> unavailable();
        };
    }

    /**
     * Closes a producer's batch, with the requests it sent under it and,
     * if known, their documents, as a JSON body
     * {@code {"requests": n, "documents": m}} (docs/PIPELINE-ACCOUNTING.md
     * §14). Answers what the batch is closed with and the requests that
     * arrived; {@code 409} if it was closed already with other totals,
     * {@code 404} where the pipeline keeps no declarations.
     *
     * @param name    the intake named in the path
     * @param batch   the batch
     * @param request the request
     * @return the answer
     * @throws IOException if the body can't be read
     */
    @PostMapping("/intakes/{intake}/batches/{batch}/close")
    public ResponseEntity<String> close(@PathVariable("intake") String name,
            @PathVariable("batch") String batch, HttpServletRequest request)
            throws IOException
    {
        if (!intake.equals(name) || !service.declares())
        {
            return answer(HttpStatus.NOT_FOUND, null);
        }
        if (sender(SecurityContextHolder.getContext().getAuthentication())
                == null)
        {
            return answer(HttpStatus.FORBIDDEN, null);
        }
        if (!AccountingDeclared.BATCH_ID.matcher(batch).matches())
        {
            return answer(HttpStatus.BAD_REQUEST, null);
        }
        Map<String, Object> body;
        try
        {
            body = JSONObjectUtils.parse(new String(request.getInputStream()
                    .readNBytes(4096), StandardCharsets.UTF_8));
        }
        catch (ParseException notJson)
        {
            return answer(HttpStatus.BAD_REQUEST, null);
        }
        Long requests = whole(body.get("requests"));
        Long documents = whole(body.get("documents"));
        if (requests == null || (body.get("documents") != null
                && documents == null))
        {
            return answer(HttpStatus.BAD_REQUEST, null);
        }
        AccountingDeclared.Closed closed;
        try
        {
            closed = service.close(batch, requests, documents);
        }
        catch (IllegalStateException unkept)
        {
            return unavailable();
        }
        boolean same = closed.form() == AccountingDeclared.Form.PUSH
                && requests.equals(closed.units())
                && Objects.equals(documents, closed.documents());
        String json = "{\"batch\":\"" + batch + "\",\"requests\":"
                + closed.units() + ",\"documents\":" + closed.documents()
                + ",\"arrived\":" + closed.arrived() + "}";
        return answer(same ? HttpStatus.OK : HttpStatus.CONFLICT, json);
    }

    /**
     * A whole number from a JSON body.
     *
     * @param value the value
     * @return it; null if it isn't a whole number from 0
     */
    private static Long whole(Object value)
    {
        if (value instanceof Number number && number.doubleValue() >= 0
                && number.doubleValue() == Math.rint(number.doubleValue())
                && number.doubleValue() < 1e15)
        {
            return number.longValue();
        }
        return null;
    }

    /**
     * A {@code 503}, with when to try again.
     *
     * @return the answer
     */
    private ResponseEntity<String> unavailable()
    {
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                .cacheControl(CacheControl.noStore())
                .header("Retry-After", Long.toString(retryAfterSeconds))
                .build();
    }

    /**
     * The answer to a sender past its pushes a minute: audited once a run,
     * counted each time.
     *
     * @param sender the sender
     * @param first  whether it is the first of a run turned away
     * @return 429 with {@code Retry-After}
     */
    private ResponseEntity<String> limited(String sender, boolean first)
    {
        if (first)
        {
            Telemetry.get().auditWarn("push.rate_limited",
                    Fields.of(Attr.INTAKE, intake));
        }
        Telemetry.get().pushed(intake, "limited", 0);
        return ResponseEntity.status(HttpStatus.TOO_MANY_REQUESTS)
                .cacheControl(CacheControl.noStore())
                .header("Retry-After",
                        Long.toString(rateLimit.secondsUntilNext(sender)))
                .build();
    }

    /**
     * Who an authentication names, to scope idempotency keys: the token's
     * issuer and subject, or the client certificate's canonical subject.
     *
     * @param authentication the authentication; may be null
     * @return the sender; null if not authenticated
     */
    static String sender(Authentication authentication)
    {
        if (authentication == null || !authentication.isAuthenticated())
        {
            return null;
        }
        if (authentication instanceof JwtAuthenticationToken token)
        {
            Jwt jwt = token.getToken();
            String issuer = jwt.getIssuer() == null ? ""
                    : jwt.getIssuer().toString();
            return "oauth2\u0000" + issuer + "\u0000" + jwt.getSubject();
        }
        return "mtls\u0000" + authentication.getName();
    }

    /**
     * An answer, never cached.
     *
     * @param status the HTTP status
     * @param json   the body; null for none
     * @return the answer
     */
    private static ResponseEntity<String> answer(HttpStatus status,
            String json)
    {
        ResponseEntity.BodyBuilder answer = ResponseEntity.status(status)
                .cacheControl(CacheControl.noStore());
        return json == null ? answer.build()
                : answer.contentType(MediaType.APPLICATION_JSON).body(json);
    }
}
