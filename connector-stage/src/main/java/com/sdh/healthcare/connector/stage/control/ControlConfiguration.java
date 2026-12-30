/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.control;

import com.sdh.healthcare.connector.core.telemetry.Attr;
import com.sdh.healthcare.connector.core.telemetry.Expiries;
import com.sdh.healthcare.connector.core.telemetry.Telemetry;
import com.sdh.healthcare.connector.runtime.LeaseDatabase;
import com.sdh.healthcare.connector.runtime.compliance.ComplianceConfiguration;
import com.sdh.healthcare.connector.runtime.compliance.LocationRecorder;
import com.sdh.healthcare.connector.stage.ClientRevocation;
import com.sdh.healthcare.connector.stage.RevocationChecker;
import com.sdh.healthcare.connector.stage.RevokingTrustManager;
import com.sdh.healthcare.connector.stage.ListenAddress;
import com.sdh.healthcare.connector.stage.admin.AuditTarget;
import com.zaxxer.hikari.HikariDataSource;
import jakarta.servlet.DispatcherType;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.net.InetAddress;
import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.apache.catalina.connector.Connector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.ImportAutoConfiguration;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.http.converter.autoconfigure.HttpMessageConvertersAutoConfiguration;
import org.springframework.boot.jackson.autoconfigure.JacksonAutoConfiguration;
import org.springframework.boot.security.autoconfigure.SecurityAutoConfiguration;
import org.springframework.boot.security.autoconfigure.web.servlet.SecurityFilterAutoConfiguration;
import org.springframework.boot.security.autoconfigure.web.servlet.ServletWebSecurityAutoConfiguration;
import org.springframework.boot.servlet.autoconfigure.HttpEncodingAutoConfiguration;
import org.springframework.boot.ssl.DefaultSslBundleRegistry;
import org.springframework.boot.ssl.SslBundle;
import org.springframework.boot.ssl.pem.PemSslStoreBundle;
import org.springframework.boot.ssl.pem.PemSslStoreDetails;
import org.springframework.boot.tomcat.autoconfigure.servlet.TomcatServletWebServerAutoConfiguration;
import org.springframework.boot.tomcat.servlet.TomcatServletWebServerFactory;
import org.springframework.boot.web.server.Ssl;
import org.springframework.boot.web.server.WebServerFactoryCustomizer;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.boot.webmvc.autoconfigure.DispatcherServletAutoConfiguration;
import org.springframework.boot.webmvc.autoconfigure.WebMvcAutoConfiguration;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.core.Ordered;
import org.springframework.core.convert.converter.Converter;
import org.springframework.core.env.ConfigurableEnvironment;
import org.springframework.core.io.ClassPathResource;
import org.springframework.http.HttpMethod;
import org.springframework.security.authentication.AbstractAuthenticationToken;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.annotation.web.configuration.EnableWebSecurity;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.AuthenticationException;
import org.springframework.security.core.GrantedAuthority;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.core.userdetails.User;
import org.springframework.security.core.userdetails.UserDetailsService;
import org.springframework.security.core.userdetails.UsernameNotFoundException;
import org.springframework.security.oauth2.core.DelegatingOAuth2TokenValidator;
import org.springframework.security.oauth2.core.OAuth2Error;
import org.springframework.security.oauth2.core.OAuth2TokenValidator;
import org.springframework.security.oauth2.core.OAuth2TokenValidatorResult;
import org.springframework.security.oauth2.jose.jws.SignatureAlgorithm;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.security.oauth2.jwt.JwtIssuerValidator;
import org.springframework.security.oauth2.jwt.JwtTimestampValidator;
import org.springframework.security.oauth2.jwt.JwtValidationException;
import org.springframework.security.oauth2.jwt.JwtValidators;
import org.springframework.security.oauth2.jwt.NimbusJwtDecoder;
import org.springframework.security.oauth2.jwt.SupplierJwtDecoder;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationConverter;
import org.springframework.security.web.AuthenticationEntryPoint;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.security.web.access.AccessDeniedHandler;
import org.springframework.security.web.util.matcher.RequestMatcher;
import org.springframework.web.filter.OncePerRequestFilter;
import org.springframework.web.servlet.function.RequestPredicates;
import org.springframework.web.servlet.function.RouterFunction;
import org.springframework.web.servlet.function.RouterFunctions;
import org.springframework.web.servlet.function.ServerRequest;
import org.springframework.web.servlet.function.ServerResponse;

/**
 * A stage's control API (CONTROL-API-DESIGN.md §1, §2, §4): Tomcat on the
 * API's port with TLS, and on a plain probe port that serves only liveness
 * and readiness; Spring Security, which lets through only an authenticated
 * {@code GET}, {@code POST} or {@code DELETE} of the API's paths, by
 * OIDC bearer token or by client
 * certificate; the routes; and the API's audit journal. Every request is
 * stateless: no session, no cookie, no saved request.
 *
 * <p>Only the auto-configurations the API needs are imported, so nothing
 * else of Spring Boot's (a generated login, an error page that shows a
 * failure's message) is ever served.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
@Configuration(proxyBeanMethods = false)
@EnableWebSecurity
@EnableConfigurationProperties(ControlSettings.class)
@ImportAutoConfiguration({TomcatServletWebServerAutoConfiguration.class,
        DispatcherServletAutoConfiguration.class,
        WebMvcAutoConfiguration.class,
        HttpMessageConvertersAutoConfiguration.class,
        JacksonAutoConfiguration.class, HttpEncodingAutoConfiguration.class,
        SecurityAutoConfiguration.class,
        ServletWebSecurityAutoConfiguration.class,
        SecurityFilterAutoConfiguration.class})
@Import(ComplianceConfiguration.class)
public class ControlConfiguration
{

    /** The SSL bundle the API's server uses. */
    static final String BUNDLE = "sdh-control";

    /** Logs where the sealing keys and debug cases are kept, if unshared. */
    private static final Logger LOG =
            LoggerFactory.getLogger(ControlConfiguration.class);

    /** The liveness probe's path. */
    static final String LIVE = "/livez";

    /** The readiness probe's path. */
    static final String READY = "/readyz";

    /** The OpenAPI description's path. */
    static final String OPENAPI = ControlRoute.PREFIX + "/openapi.yaml";

    /** Where the OpenAPI description is, on the class path. */
    static final String OPENAPI_RESOURCE = "control/openapi-v1.yaml";

    /** The methods the API serves. */
    static final Set<String> API_METHODS = Set.of("GET", "POST", "PUT",
            "DELETE");

    /** The control API's connections to the database. */
    static final int POOL = 4;

    /** The longest a principal's name may be. */
    static final int PRINCIPAL_LIMIT = 256;

    /**
     * The signatures a token may have: the RSA and elliptic-curve ones an
     * issuer's public keys can check. Shared-secret and unsigned tokens are
     * never accepted.
     */
    static final Set<SignatureAlgorithm> SIGNATURES = Set.of(
            SignatureAlgorithm.RS256, SignatureAlgorithm.RS384,
            SignatureAlgorithm.RS512, SignatureAlgorithm.PS256,
            SignatureAlgorithm.PS384, SignatureAlgorithm.PS512,
            SignatureAlgorithm.ES256, SignatureAlgorithm.ES384,
            SignatureAlgorithm.ES512);

    /** Created by Spring. */
    public ControlConfiguration()
    {
    }

    /**
     * Sets up Tomcat: the API's port, with TLS and, for mTLS, a client
     * certificate from a trusted CA; and the probe port, plain. The
     * settings are checked first, so a control API that couldn't
     * authenticate its callers never listens.
     *
     * @param settings the control API's settings
     * @param crl      the client certificates' revocation list
     * @return the customizer
     */
    @Bean
    WebServerFactoryCustomizer<TomcatServletWebServerFactory> controlServer(
            ControlSettings settings, ClientRevocation crl)
    {
        settings.check();
        return new ServerCustomizer(settings, crl);
    }

    /**
     * The client certificates' revocation checks, for mTLS: lists, OCSP,
     * or both; nothing when neither is set.
     *
     * @param settings the control API's settings
     * @return the list, stopped with the server
     */
    @Bean(destroyMethod = "close")
    ClientRevocation controlCrl(ControlSettings settings)
    {
        ControlSettings.Mtls mtls = settings.auth().mtls();
        boolean checked = settings.auth().mode()
                == ControlSettings.Mode.MTLS && settings.tls().enabled();
        return new ClientRevocation(RevokingTrustManager.Control.LISTENER,
                checked ? mtls.revocation()
                        : RevocationChecker.Settings.none());
    }

    /**
     * The API's audit journal and audit export, open for the server's
     * life.
     *
     * @param commands the stage's operator commands
     * @param context  the context, for the stage's settings
     * @return the journal
     * @throws Exception if it can't be opened, when the API doesn't start
     */
    @Bean(destroyMethod = "close")
    ControlJournal controlJournal(ControlServer.Commands commands,
            ApplicationContext context) throws Exception
    {
        return ControlJournal.open(commands.cli(),
                stageSettings(commands, context));
    }

    /**
     * Serves the operations.
     *
     * @param commands the stage's operator commands
     * @param context  the context, for the stage's settings
     * @param control  the control API's settings
     * @param journal  the API's journal, open before any request
     * @param store    the idempotency keys and operation records
     * @param keys     the principals' sealing keys
     * @param results  the break-glass results
     * @param cases    the debug cases
     * @return the service, running approved operations until it closes
     */
    @Bean(initMethod = "start", destroyMethod = "close")
    ControlService controlService(ControlServer.Commands commands,
            ApplicationContext context, ControlSettings control,
            ControlJournal journal, ControlStore store, OperatorKeys keys,
            ControlResults results, DebugCases cases)
    {
        ControlService service = new ControlService(commands.cli(),
                stageSettings(commands, context), control, store, keys,
                results, cases, ComplianceConfiguration.settings(
                        (ConfigurableEnvironment) context.getEnvironment()));
        // The stages the closer balances across, so a report read here
        // agrees with the period's close (PIPELINE-ACCOUNTING.md §16).
        service.accountingStages(Binder.get(context.getEnvironment())
                .bind("sdh.accounting.stages",
                        Bindable.listOf(String.class)).orElse(null));
        return service;
    }

    /**
     * The break-glass results, held encrypted under the stage's records
     * KEK beside the stage's audit journal.
     *
     * @param controlDatabase the pool
     * @param commands        the stage's operator commands
     * @param context         the context, for the stage's settings
     * @param journal         the API's journal, which holds the stage's
     *                        keys
     * @return the results
     */
    @Bean
    ControlResults controlResults(HikariDataSource controlDatabase,
            ControlServer.Commands commands, ApplicationContext context,
            ControlJournal journal)
    {
        try (AuditTarget target = commands.cli().stage().audit()
                .apply(stageSettings(commands, context)))
        {
            return new ControlResults(controlDatabase,
                    target.tables().schema(), journal.wrap(),
                    journal.resultKek());
        }
    }

    /**
     * The principals' sealing keys, in the pipeline's shared control schema
     * ({@code sdh.control.shared-schema}), or, unset, beside the stage's
     * audit journal.
     *
     * @param controlDatabase the pool
     * @param commands        the stage's operator commands
     * @param context         the context, for the stage's settings
     * @param control         the control API's settings
     * @return the keys
     */
    @Bean
    OperatorKeys operatorKeys(HikariDataSource controlDatabase,
            ControlServer.Commands commands, ApplicationContext context,
            ControlSettings control)
    {
        return new OperatorKeys(controlDatabase,
                sharedSchema(commands, context, control));
    }

    /**
     * The debug cases and their grants, in the pipeline's shared control
     * schema ({@code sdh.control.shared-schema}), where every stage's
     * control API finds them, or, unset, beside the stage's audit journal.
     *
     * @param controlDatabase the pool
     * @param commands        the stage's operator commands
     * @param context         the context, for the stage's settings
     * @param control         the control API's settings
     * @return the cases
     */
    @Bean
    DebugCases debugCases(HikariDataSource controlDatabase,
            ControlServer.Commands commands, ApplicationContext context,
            ControlSettings control)
    {
        if (control.sharedSchema() == null)
        {
            LOG.warn("sdh.control.shared-schema is unset: this stage's"
                    + " control API keeps its sealing keys and debug cases"
                    + " to itself, so a case or key made here isn't known"
                    + " at the pipeline's other stages");
        }
        return new DebugCases(controlDatabase,
                sharedSchema(commands, context, control),
                control.approval().ttl(), control.debug().review());
    }

    /**
     * The schema the sealing keys and debug cases are kept in: the
     * pipeline's shared control schema, or, unset, the stage's own.
     *
     * @param commands the stage's operator commands
     * @param context  the context, for the stage's settings
     * @param control  the control API's settings
     * @return the schema; null for none
     */
    static String sharedSchema(ControlServer.Commands commands,
            ApplicationContext context, ControlSettings control)
    {
        if (control.sharedSchema() != null)
        {
            return control.sharedSchema();
        }
        try (AuditTarget target = commands.cli().stage().audit()
                .apply(stageSettings(commands, context)))
        {
            return target.tables().schema();
        }
    }

    /**
     * The control API's connections to the pipeline's database, for its
     * idempotency keys and operation records.
     *
     * @param commands the stage's operator commands
     * @param context  the context, for the stage's settings
     * @return the pool
     */
    @Bean(destroyMethod = "close")
    HikariDataSource controlDatabase(ControlServer.Commands commands,
            ApplicationContext context)
    {
        try (AuditTarget target = commands.cli().stage().audit()
                .apply(stageSettings(commands, context)))
        {
            return LeaseDatabase.dataSource(target.lease().jdbc(),
                    "sdh-control", POOL);
        }
    }

    /**
     * Keeps where the control API's own data goes, for the pipeline's
     * location report (DATA-BOUNDARY.md, B6): its settings may name what
     * the stage's don't, such as an identity provider.
     *
     * @param controlDatabase the pool
     * @param commands        the stage's operator commands
     * @param context         the context, for the stage's settings
     * @return the recorder, started
     */
    @Bean(destroyMethod = "close")
    LocationRecorder locationRecorder(HikariDataSource controlDatabase,
            ControlServer.Commands commands, ApplicationContext context)
    {
        try (AuditTarget target = commands.cli().stage().audit()
                .apply(stageSettings(commands, context)))
        {
            return LocationRecorder.start(controlDatabase, target.source(),
                    LocationRecorder.CONTROL);
        }
    }

    /**
     * The idempotency keys and operation records, beside the stage's audit
     * journal.
     *
     * @param controlDatabase the pool
     * @param commands        the stage's operator commands
     * @param context         the context, for the stage's settings
     * @return the store
     */
    @Bean
    ControlStore controlStore(HikariDataSource controlDatabase,
            ControlServer.Commands commands, ApplicationContext context)
    {
        try (AuditTarget target = commands.cli().stage().audit()
                .apply(stageSettings(commands, context)))
        {
            return new ControlStore(controlDatabase,
                    target.tables().schema());
        }
    }

    /**
     * The stage's settings, bound as the stage binds them.
     *
     * @param commands the stage's operator commands
     * @param context  the context
     * @return the settings
     */
    private static Object stageSettings(ControlServer.Commands commands,
            ApplicationContext context)
    {
        return context.getBean(commands.cli().stage().settings());
    }

    /**
     * The routes: the probes, the OpenAPI description, each query and
     * action, and the operation records.
     *
     * @param service the service
     * @return the routes
     */
    @Bean
    RouterFunction<ServerResponse> controlRoutes(ControlService service)
    {
        RouterFunctions.Builder routes = RouterFunctions.route()
                .GET(LIVE, request -> ServerResponse.ok()
                        .contentType(org.springframework.http.MediaType
                                .TEXT_PLAIN).body("ok"))
                .GET(READY, request -> service.serves()
                        ? ServerResponse.ok().contentType(
                                org.springframework.http.MediaType
                                        .TEXT_PLAIN).body("ready")
                        : ServerResponse.status(503).contentType(
                                org.springframework.http.MediaType
                                        .TEXT_PLAIN).body("held: this"
                                        + " release isn't the workers'"))
                .GET(OPENAPI, request -> ServerResponse.ok()
                        .contentType(org.springframework.http.MediaType
                                .parseMediaType("application/yaml"))
                        .body(new ClassPathResource(OPENAPI_RESOURCE)));
        for (ControlRoute route : ControlRoute.all())
        {
            routes.route(RequestPredicates.method(HttpMethod.valueOf(
                    route.method())).and(RequestPredicates.path(
                            route.path())),
                    request -> serve(service, route, request));
        }
        routes.GET(ControlService.OPERATIONS, request -> operations(service,
                null, request));
        routes.GET(ControlService.OPERATIONS + "/{id}", request ->
                operations(service, request.pathVariable("id"), request));
        for (ControlService.Decision decision
                : ControlService.Decision.values())
        {
            routes.POST(ControlService.OPERATIONS + "/{id}/"
                    + decision.wire(), request -> decide(service,
                            request.pathVariable("id"), decision, request));
        }
        routes.GET(ControlService.OPERATIONS + "/{id}/result", request ->
        {
            Authentication caller = caller(request);
            String id = request.pathVariable("id");
            return ServerResponse.ok().build((in, out) ->
            {
                service.result(caller, id, CallOrigin.of(in), out);
                return null;
            });
        });
        return routes.build();
    }

    /**
     * Serves a request for the operation records.
     *
     * @param service the service
     * @param id      the operation's ID, as given; null to list
     * @param request the request
     * @return the response, written by the service
     */
    private static ServerResponse operations(ControlService service,
            String id, ServerRequest request)
    {
        Authentication caller = caller(request);
        return ServerResponse.ok().build((in, out) ->
        {
            service.operations(caller, id, in.getParameterMap(),
                    CallOrigin.of(in), out);
            return null;
        });
    }

    /**
     * Serves a decision on an operation that needs a second person.
     *
     * @param service  the service
     * @param id       the operation's ID, as given
     * @param decision what is asked
     * @param request  the request
     * @return the response, written by the service
     */
    private static ServerResponse decide(ControlService service, String id,
            ControlService.Decision decision, ServerRequest request)
    {
        Authentication caller = caller(request);
        return ServerResponse.ok().build((in, out) ->
        {
            byte[] body = in.getInputStream().readNBytes(
                    ControlService.MAX_DECISION + 1);
            if (body.length > ControlService.MAX_DECISION)
            {
                ControlService.send(out, ControlService.problem(413,
                        "too-large", "The body is over "
                                + ControlService.MAX_DECISION + " bytes",
                        null), null);
                return null;
            }
            service.decide(caller, id, decision, body, CallOrigin.of(in),
                    out);
            return null;
        });
    }

    /**
     * The authenticated caller of a request.
     *
     * @param request the request
     * @return the caller
     */
    private static Authentication caller(ServerRequest request)
    {
        return (Authentication) request.servletRequest().getUserPrincipal();
    }

    /**
     * Serves one request of a route.
     *
     * @param service the service
     * @param route   the route
     * @param request the request
     * @return the response, written by the service
     */
    private static ServerResponse serve(ControlService service,
            ControlRoute route, ServerRequest request)
    {
        Authentication caller = caller(request);
        return ServerResponse.ok().build((in, out) ->
        {
            byte[] body = in.getInputStream().readNBytes(
                    ControlService.MAX_BODY + 1);
            if (body.length > ControlService.MAX_BODY)
            {
                ControlService.send(out, ControlService.problem(413,
                        "too-large", "The body is over "
                                + ControlService.MAX_BODY + " bytes",
                        null), null);
                return null;
            }
            service.serve(new ControlService.Call(route, caller,
                    request.pathVariables(), in.getParameterMap(),
                    in.getHeader("Idempotency-Key"), in.getRequestURI(),
                    body, CallOrigin.of(in)), out);
            return null;
        });
    }

    /**
     * Checks bearer tokens: signed by the issuer's keys, from the issuer,
     * for the audience, in date, issued for no longer than allowed, and
     * naming the caller. The issuer's keys are fetched on the first
     * request, so the API starts while the issuer is down.
     *
     * @param settings the control API's settings
     * @return the decoder
     */
    static JwtDecoder jwtDecoder(ControlSettings settings)
    {
        ControlSettings.Jwt jwt = settings.auth().jwt();
        return new SupplierJwtDecoder(() ->
        {
            NimbusJwtDecoder decoder = (jwt.jwkSetUri() != null
                    && !jwt.jwkSetUri().isBlank()
                    ? NimbusJwtDecoder.withJwkSetUri(jwt.jwkSetUri())
                    : NimbusJwtDecoder.withIssuerLocation(jwt.issuerUri()))
                    .jwsAlgorithms(algorithms ->
                    {
                        algorithms.clear();
                        algorithms.addAll(SIGNATURES);
                    })
                    .build();
            decoder.setJwtValidator(validator(jwt));
            return decoder;
        });
    }

    /**
     * The checks a token must pass, each failing with its reason's class
     * ({@link Refusal}), the first failed of them named in the audit.
     * Spring's own checks run last as well, for any they add.
     *
     * @param jwt the token settings
     * @return the validator
     */
    static OAuth2TokenValidator<Jwt> validator(ControlSettings.Jwt jwt)
    {
        String audience = jwt.audience();
        Duration longest = jwt.maxLifetime();
        return new DelegatingOAuth2TokenValidator<>(
                classed(Refusal.ISSUER,
                        new JwtIssuerValidator(jwt.issuerUri())),
                classed(Refusal.AUDIENCE, token -> audience(token,
                        jwt.audienceClaim(), audience)),
                classed(Refusal.EXPIRED, new JwtTimestampValidator()),
                classed(Refusal.LIFETIME, token -> lifetime(token, longest)),
                classed(Refusal.MFA, token -> mfa(token, jwt.mfa())),
                classed(Refusal.PRINCIPAL, token -> principal(
                        token.getClaimAsString(jwt.principalClaim())) != null
                        ? OAuth2TokenValidatorResult.success()
                        : failure("The token names no caller")),
                classed(Refusal.OTHER, JwtValidators.createDefaultWithIssuer(
                        jwt.issuerUri())));
    }

    /**
     * A check whose failures carry a reason's class.
     *
     * @param reason the class
     * @param check  the check
     * @return the check, its failures classed
     */
    private static OAuth2TokenValidator<Jwt> classed(String reason,
            OAuth2TokenValidator<Jwt> check)
    {
        return token ->
        {
            OAuth2TokenValidatorResult result = check.validate(token);
            if (!result.hasErrors())
            {
                return result;
            }
            return OAuth2TokenValidatorResult.failure(result.getErrors()
                    .stream().map(error -> (OAuth2Error) new Refusal(reason,
                            error.getDescription()))
                    .toList());
        };
    }

    /**
     * Checks that a token names the audience: in {@code aud}, a list or a
     * single name, or in the claim an issuer uses instead, such as
     * Cognito's {@code client_id}.
     *
     * @param token    the token
     * @param claim    the claim that names the audience
     * @param audience the audience it must name
     * @return the result
     */
    static OAuth2TokenValidatorResult audience(Jwt token, String claim,
            String audience)
    {
        return values(token.getClaims().get(claim)).contains(audience)
                ? OAuth2TokenValidatorResult.success()
                : failure("The token is for another audience");
    }

    /**
     * Checks that a token was issued for no longer than allowed: one with
     * no issue or expiry time is refused.
     *
     * @param token   the token
     * @param longest the longest allowed
     * @return the result
     */
    static OAuth2TokenValidatorResult lifetime(Jwt token, Duration longest)
    {
        Instant issued = token.getIssuedAt();
        Instant expires = token.getExpiresAt();
        if (issued == null || expires == null)
        {
            return failure("The token has no issue or expiry time");
        }
        return Duration.between(issued, expires).compareTo(longest) > 0
                ? failure("The token was issued for too long")
                : OAuth2TokenValidatorResult.success();
    }

    /**
     * Checks that a token shows a multi-factor sign-in, if that is
     * required: an accepted {@code acr} value, or an accepted {@code amr}
     * method, among those it gives, each claim a single value or a list,
     * under the name the settings give it.
     *
     * @param token the token
     * @param mfa   what is accepted
     * @return the result; success if nothing is required
     */
    static OAuth2TokenValidatorResult mfa(Jwt token, ControlSettings.Mfa mfa)
    {
        if (mfa == null || !mfa.required())
        {
            return OAuth2TokenValidatorResult.success();
        }
        List<String> acr = values(token.getClaims().get(mfa.acrClaimName()));
        List<String> amr = values(token.getClaims().get(mfa.amrClaimName()));
        if (acr.stream().anyMatch(mfa.acrValues()::contains)
                || amr.stream().anyMatch(mfa.amrMethods()::contains))
        {
            return OAuth2TokenValidatorResult.success();
        }
        return failure("The token shows no multi-factor sign-in");
    }

    /**
     * A claim's values: a single text, or a list's texts. Anything else,
     * an object or a number, has none, so it never matches.
     *
     * @param claim the claim; null if the token hasn't it
     * @return its values
     */
    private static List<String> values(Object claim)
    {
        if (claim instanceof String single)
        {
            return List.of(single);
        }
        if (claim instanceof Collection<?> listed)
        {
            return listed.stream().filter(String.class::isInstance)
                    .map(String.class::cast).toList();
        }
        return List.of();
    }

    /**
     * A caller's name, if it is one the audit can record: present, not
     * too long, and with no control characters.
     *
     * @param name the name
     * @return it; null if it isn't usable
     */
    static String principal(String name)
    {
        if (name == null || name.isBlank() || name.length() > PRINCIPAL_LIMIT
                || name.chars().anyMatch(Character::isISOControl))
        {
            return null;
        }
        return name;
    }

    /**
     * A token check's failure.
     *
     * @param why the reason, which names no claim's value
     * @return the result
     */
    private static OAuth2TokenValidatorResult failure(String why)
    {
        return OAuth2TokenValidatorResult.failure(
                new OAuth2Error("invalid_token", why, null));
    }

    /**
     * A token as its caller: named by the principal claim, with an
     * authority for each role in the roles claim, a list or names
     * separated by spaces.
     *
     * @param jwt the token settings
     * @return the converter
     */
    static Converter<Jwt, AbstractAuthenticationToken> tokenCaller(
            ControlSettings.Jwt jwt)
    {
        JwtAuthenticationConverter converter = new JwtAuthenticationConverter();
        converter.setPrincipalClaimName(jwt.principalClaim());
        converter.setJwtGrantedAuthoritiesConverter(token ->
                roles(claim(token.getClaims(), jwt.rolesClaim())));
        return converter;
    }

    /**
     * A claim by its name, or else by a path of names separated by dots,
     * each but the last naming an object: {@code realm_access.roles}. A
     * name with dots of its own, such as a URL a provider uses for a
     * custom claim, is found as it is first.
     *
     * @param claims the token's claims
     * @param path   the claim's name or path
     * @return the claim; null if there is none
     */
    static Object claim(Map<String, Object> claims, String path)
    {
        if (claims.containsKey(path))
        {
            return claims.get(path);
        }
        Object at = claims;
        for (String name : path.split("\\.", -1))
        {
            if (!(at instanceof Map<?, ?> object))
            {
                return null;
            }
            at = object.get(name);
        }
        return at;
    }

    /**
     * A roles claim's roles, as authorities.
     *
     * @param claim the claim: a list, or names separated by spaces
     * @return the authorities
     */
    static Collection<GrantedAuthority> roles(Object claim)
    {
        List<String> names;
        if (claim instanceof Collection<?> listed)
        {
            names = listed.stream().map(String::valueOf).toList();
        }
        else if (claim instanceof String spaced)
        {
            names = List.of(spaced.trim().split("\\s+"));
        }
        else
        {
            names = List.of();
        }
        return names.stream().filter(name -> !name.isBlank())
                .map(name -> (GrantedAuthority) new SimpleGrantedAuthority(
                        ControlService.ROLE + name))
                .toList();
    }

    /**
     * Client certificates' callers, for mTLS: each listed subject with its
     * roles. Any other subject is refused, even from a trusted CA.
     *
     * @param settings the control API's settings
     * @return the lookup
     */
    static UserDetailsService certificateCallers(ControlSettings settings)
    {
        return subject ->
        {
            List<String> roles = settings.certificateRoles(subject);
            if (roles == null || principal(subject) == null)
            {
                throw new UsernameNotFoundException("Subject not listed");
            }
            return new User(subject, "", roles.stream()
                    .map(role -> new SimpleGrantedAuthority(
                            ControlService.ROLE + role))
                    .toList());
        };
    }

    /**
     * Tells where each call of the API comes from, before anything else is
     * done with it, and refuses, and audits, one from outside the networks
     * the operator allows ({@code sdh.control.allowed-networks}). The probe
     * port isn't the API's: the kubelet calls it.
     *
     * @param settings the control API's settings
     * @return the filter, ahead of the sign-in's
     */
    @Bean
    FilterRegistrationBean<OncePerRequestFilter> controlOrigin(
            ControlSettings settings)
    {
        List<NetworkRange> proxies = settings.proxies();
        List<NetworkRange> networks = settings.networks();
        FilterRegistrationBean<OncePerRequestFilter> filter =
                new FilterRegistrationBean<>(new OncePerRequestFilter()
                {

                    @Override
                    protected void doFilterInternal(
                            HttpServletRequest request,
                            HttpServletResponse response, FilterChain chain)
                            throws ServletException, IOException
                    {
                        CallOrigin origin = CallOrigin.keep(request,
                                proxies);
                        if (request.getLocalPort() == settings.probePort()
                                || networks.isEmpty()
                                || origin.from(networks))
                        {
                            chain.doFilter(request, response);
                            return;
                        }
                        elsewhere(origin, response);
                    }
                });
        filter.setOrder(Ordered.HIGHEST_PRECEDENCE);
        return filter;
    }

    /**
     * Refuses, and audits, a call from outside the allowed networks. The
     * answer doesn't say which those are.
     *
     * @param origin   where it comes from
     * @param response where the refusal goes
     * @throws IOException if it can't be written
     */
    private static void elsewhere(CallOrigin origin,
            HttpServletResponse response) throws IOException
    {
        String requestId = UUID.randomUUID().toString();
        Telemetry.get().auditWarn("control.network_refused", origin.fields()
                .with(Attr.REQUEST_ID, requestId)
                .with(Attr.DECISION, "network-not-allowed")
                .with(Attr.RESULT, "refused"));
        ControlService.send(response, ControlService.problem(403,
                "network-not-allowed", null, requestId), requestId);
    }

    /**
     * Lets through only an authenticated request of the API's paths on
     * its port, and only the probes on the probe port. A request refused
     * for want of a credential is audited.
     *
     * @param http     the security builder
     * @param settings the control API's settings
     * @return the filter chain
     * @throws Exception if it can't be built
     */
    @Bean
    SecurityFilterChain controlSecurity(HttpSecurity http,
            ControlSettings settings) throws Exception
    {
        int probePort = settings.probePort();
        RequestMatcher onProbePort =
                request -> request.getLocalPort() == probePort;
        RequestMatcher probe = request -> onProbePort.matches(request)
                && HttpMethod.GET.matches(request.getMethod())
                && (LIVE.equals(request.getRequestURI())
                        || READY.equals(request.getRequestURI()));
        RequestMatcher api = request -> !onProbePort.matches(request)
                && API_METHODS.contains(request.getMethod())
                && request.getRequestURI().startsWith(
                        ControlRoute.PREFIX + "/");
        AuthenticationEntryPoint unauthenticated = (request, response,
                failure) -> unauthenticated(settings, failure, request,
                        response);
        AccessDeniedHandler denied = (request, response, failure) ->
                ControlService.send(response, ControlService.problem(403,
                        "forbidden", null, null), null);
        http.csrf(csrf -> csrf.disable())
                .sessionManagement(session -> session.sessionCreationPolicy(
                        SessionCreationPolicy.STATELESS))
                .requestCache(cache -> cache.disable())
                .exceptionHandling(handling -> handling
                        .authenticationEntryPoint(unauthenticated)
                        .accessDeniedHandler(denied))
                .authorizeHttpRequests(requests -> requests
                        // An error dispatch only follows a request that was
                        // already let through or refused.
                        .dispatcherTypeMatchers(DispatcherType.ERROR)
                        .permitAll()
                        .requestMatchers(probe).permitAll()
                        .requestMatchers(api).authenticated()
                        .anyRequest().denyAll());
        if (settings.auth().mode() == ControlSettings.Mode.JWT)
        {
            ControlSettings.Jwt jwt = settings.auth().jwt();
            http.oauth2ResourceServer(server -> server
                    .authenticationEntryPoint(unauthenticated)
                    .accessDeniedHandler(denied)
                    .jwt(token -> token.decoder(jwtDecoder(settings))
                            .jwtAuthenticationConverter(tokenCaller(jwt))));
        }
        else
        {
            http.x509(x509 -> x509
                    .x509PrincipalExtractor(certificate ->
                            ControlSettings.canonical(certificate
                                    .getSubjectX500Principal().getName()))
                    .userDetailsService(certificateCallers(settings)));
        }
        return http.build();
    }

    /**
     * Refuses, and audits, a request without a valid credential. The
     * event names why by the reason's class alone ({@link Refusal}),
     * never a claim's value.
     *
     * @param settings the control API's settings
     * @param failure  why it was refused
     * @param request  the request
     * @param response where the refusal goes
     * @throws IOException if it can't be written
     */
    private static void unauthenticated(ControlSettings settings,
            AuthenticationException failure, HttpServletRequest request,
            HttpServletResponse response)
            throws IOException
    {
        String requestId = UUID.randomUUID().toString();
        Telemetry.get().auditWarn("control.unauthenticated", CallOrigin
                .of(request).fields()
                .with(Attr.AUTH, settings.auth().mode().name()
                        .toLowerCase(Locale.ROOT))
                .with(Attr.REQUEST_ID, requestId)
                .with(Attr.DECISION, "unauthenticated")
                .with(Attr.REASON, Refusal.of(failure))
                .with(Attr.RESULT, "refused"));
        if (settings.auth().mode() == ControlSettings.Mode.JWT)
        {
            response.setHeader("WWW-Authenticate", "Bearer");
        }
        ControlService.send(response, ControlService.problem(401,
                "unauthenticated", null, requestId), requestId);
    }

    /**
     * A token check's failure with its reason's class, which the audit of
     * a refusal names (IDENTITY-PROVIDER.md §7). A class names what was
     * wrong, never a value: {@code issuer}, {@code audience},
     * {@code expired} (past its expiry or before its start),
     * {@code lifetime} (issued for too long, or with no issue or expiry
     * time), {@code mfa}, {@code principal} (no usable caller's name),
     * {@code other}; and for a refusal no check made, {@code no-credential},
     * {@code signature} (unreadable, or not signed by the issuer's keys),
     * {@code keys-unavailable} (the issuer's keys couldn't be fetched),
     * {@code not-listed} (a client certificate's subject has no roles).
     */
    static final class Refusal extends OAuth2Error
    {

        /** For serialization, as {@link OAuth2Error} is serializable. */
        private static final long serialVersionUID = 1L;

        /** A token from another issuer. */
        static final String ISSUER = "issuer";

        /** A token for another audience. */
        static final String AUDIENCE = "audience";

        /** A token past its expiry or before its start. */
        static final String EXPIRED = "expired";

        /** A token issued for too long, or with no issue or expiry time. */
        static final String LIFETIME = "lifetime";

        /** A token that shows no multi-factor sign-in. */
        static final String MFA = "mfa";

        /** A token that names no caller the audit can record. */
        static final String PRINCIPAL = "principal";

        /** A token refused by another of Spring's checks. */
        static final String OTHER = "other";

        /** The reason's class. */
        private final String reason;

        /**
         * Creates a failure.
         *
         * @param reason      the reason's class
         * @param description what failed, naming no claim's value
         */
        Refusal(String reason, String description)
        {
            super("invalid_token", description, null);
            this.reason = reason;
        }

        /**
         * The reason's class.
         *
         * @return it
         */
        String reason()
        {
            return reason;
        }

        /**
         * The class of a refusal's reason: the first failed check's, if a
         * token's check failed, else what the failure's type says.
         *
         * @param failure why a request was refused
         * @return the class
         */
        static String of(AuthenticationException failure)
        {
            for (Throwable cause = failure; cause != null;
                    cause = cause.getCause())
            {
                if (cause instanceof JwtValidationException invalid)
                {
                    return invalid.getErrors().stream()
                            .filter(Refusal.class::isInstance)
                            .map(error -> ((Refusal) error).reason())
                            .findFirst().orElse(OTHER);
                }
            }
            String type = failure.getClass().getSimpleName();
            return switch (type)
            {
                case "InvalidBearerTokenException" -> "signature";
                case "AuthenticationServiceException" -> "keys-unavailable";
                case "UsernameNotFoundException" -> "not-listed";
                case "InsufficientAuthenticationException",
                        "AuthenticationCredentialsNotFoundException",
                        "PreAuthenticatedCredentialsNotFoundException" ->
                        "no-credential";
                default -> OTHER;
            };
        }
    }

    /** Sets up Tomcat for the control API. */
    private static final class ServerCustomizer implements
            WebServerFactoryCustomizer<TomcatServletWebServerFactory>, Ordered
    {

        /** The control API's settings. */
        private final ControlSettings settings;

        /** The client certificates' revocation list. */
        private final ClientRevocation crl;

        /**
         * Creates the customizer.
         *
         * @param settings the control API's settings
         * @param crl      the client certificates' revocation list
         */
        ServerCustomizer(ControlSettings settings, ClientRevocation crl)
        {
            this.settings = settings;
            this.crl = crl;
        }

        /**
         * Runs after Spring Boot's own customizers, so these settings win.
         *
         * @return the lowest precedence
         */
        @Override
        public int getOrder()
        {
            return Ordered.LOWEST_PRECEDENCE;
        }

        /**
         * Applies the ports, their addresses, and TLS.
         *
         * @param factory the Tomcat factory
         */
        @Override
        public void customize(TomcatServletWebServerFactory factory)
        {
            factory.setPort(settings.port());
            factory.setAddress(ListenAddress.of(settings.address(),
                    "sdh.control.address"));
            ControlSettings.Tls tls = settings.tls();
            if (tls.enabled())
            {
                boolean mtls = settings.auth().mode()
                        == ControlSettings.Mode.MTLS;
                PemSslStoreDetails key = PemSslStoreDetails
                        .forCertificates(location(tls.certificate()
                                .toString()))
                        .withPrivateKey(location(tls.key().toString()))
                        .withPrivateKeyPassword(tls.keyPassword());
                PemSslStoreDetails trust = mtls
                        ? PemSslStoreDetails.forCertificates(location(
                                settings.auth().mtls().trustedCa()
                                        .toString()))
                        : null;
                factory.setSslBundles(new DefaultSslBundleRegistry(BUNDLE,
                        SslBundle.of(new PemSslStoreBundle(key, trust))));
                Expiries.watchCertificates(Expiries.CERTIFICATE,
                        RevokingTrustManager.Control.LISTENER,
                        tls.certificate());
                Expiries.watchCertificates(Expiries.TRUSTED_CA,
                        RevokingTrustManager.Control.LISTENER,
                        mtls ? settings.auth().mtls().trustedCa() : null);
                Ssl ssl = new Ssl();
                ssl.setEnabled(true);
                ssl.setBundle(BUNDLE);
                ssl.setClientAuth(mtls ? Ssl.ClientAuth.NEED
                        : Ssl.ClientAuth.NONE);
                factory.setSsl(ssl);
                if (mtls)
                {
                    factory.addConnectorCustomizers(crl);
                }
            }
            Connector probes = new Connector(
                    TomcatServletWebServerFactory.DEFAULT_PROTOCOL);
            probes.setPort(settings.probePort());
            InetAddress probeAddress = ListenAddress.of(
                    settings.probeAddress(), "sdh.control.probe-address");
            if (probeAddress != null)
            {
                probes.setProperty("address",
                        probeAddress.getHostAddress());
            }
            factory.addAdditionalConnectors(probes);
        }

        /**
         * A file path as a resource location.
         *
         * @param path the path
         * @return the location
         */
        private static String location(String path)
        {
            return "file:" + path;
        }
    }
}
