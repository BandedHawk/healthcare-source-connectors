/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.admin;

import com.sdh.healthcare.connector.core.telemetry.Attr;
import com.sdh.healthcare.connector.core.telemetry.Telemetry;
import com.sdh.healthcare.connector.runtime.compliance.ComplianceConfiguration;
import com.sdh.healthcare.connector.runtime.compliance.ComplianceRules;
import com.sdh.healthcare.connector.runtime.config.CommonSettings;
import com.sdh.healthcare.connector.runtime.telemetry.AuditJournals;
import com.sdh.healthcare.connector.stage.ControlState;
import com.sdh.healthcare.connector.stage.StageBuild;
import java.io.OutputStream;
import java.io.PrintStream;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.function.Function;
import java.util.regex.Pattern;
import org.springframework.boot.Banner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.WebApplicationType;
import org.springframework.context.ConfigurableApplicationContext;

/**
 * A stage's operator commands: {@code java -jar <stage>.jar admin <command>
 * …} (design §11.4).
 *
 * <p>Uses the stage's own configuration (application.yml, environment,
 * {@code SPRING_APPLICATION_JSON}, {@code --a.b=c} overrides) but starts
 * none of the stage: no Camel, no lease, no writes. Every command emits an
 * {@code sdh.audit.admin.<command>} event naming the operator, which is
 * required: {@code --operator <name>} or {@code $SDH_OPERATOR}. The option
 * is for {@code kubectl exec}, which can't set an environment variable,
 * into an image with no shell or {@code env} (design §14.3).
 *
 * <p>Each run is journaled in the stage's durable audit journal (HIPAA.md
 * §3.1), as a chain of its own, unsealed, since a command holds no stage
 * key: a command whose run can't be journaled doesn't run. Every stage
 * also has the journal's own commands, {@code audit-verify},
 * {@code audit-export} and {@code audit-prune} ({@link AuditCommands}), and
 * {@code pause}, {@code resume} and {@code control-state}
 * ({@link ControlStateCommands}), which are kept beside the journal.
 *
 * <p>Exit status: 0 done, 1 failed, 2 usage error.
 *
 * @param <P> the stage's settings
 * @param <C> what its commands read from
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class AdminCli<P, C extends AutoCloseable>
{

    /**
     * The name an operator command's reads of stored records are audited
     * under (HIPAA.md §4.3); the run's own event, in the same chain, names
     * the operator.
     */
    public static final String ADMIN_READER = "sdh-admin";

    /** The environment variable naming the operator. */
    public static final String OPERATOR_ENV = "SDH_OPERATOR";

    /**
     * The same, as an option of every command; it wins over the
     * environment variable.
     */
    public static final String OPERATOR_OPTION = "operator";

    /**
     * The option, on every command, that runs one the restricted CLI
     * otherwise refuses, giving the reason (IDENTITY.md §3.2): for when the
     * control API can't be reached.
     */
    public static final String BREAK_GLASS_OPTION = "break-glass";

    /** A break-glass reason: as the control API's actions take. */
    private static final Pattern REASON = ControlState.REASON;

    /**
     * An account or ticket-style name: enough to identify who ran it,
     * nothing free-form.
     */
    private static final Pattern OPERATOR =
            Pattern.compile("[A-Za-z0-9._@+-]{1,128}");

    /** What the stage is, for usage and telemetry. */
    private final Stage<P, C> stage;

    /** The commands, by name. */
    private final Map<String, AdminCommand<C>> commands =
            new LinkedHashMap<>();

    /** The commands every stage has, on its audit journal: by name. */
    private final Map<String, AdminCommand<AuditTarget>> auditCommands =
            new LinkedHashMap<>();

    /**
     * The commands every stage has for support, on its settings in force:
     * by name.
     */
    private final Map<String, AdminCommand<SupportTarget>> supportCommands =
            new LinkedHashMap<>();

    /**
     * What a stage gives its CLI.
     *
     * @param jar           the stage's jar, for the usage text, such as
     *                      {@code file-connector.jar}
     * @param service       the service name audit events are sent under
     * @param configuration a class that binds the stage's settings
     *                      ({@code @EnableConfigurationProperties}) and
     *                      nothing else
     * @param settings      the settings' class
     * @param telemetry     the telemetry settings within them
     * @param context       opens what the commands read from
     * @param audit         where the stage's audit journal is
     * @param <P>           the stage's settings
     * @param <C>           what its commands read from
     */
    public record Stage<P, C>(String jar, String service,
            Class<?> configuration, Class<P> settings,
            Function<P, CommonSettings.Telemetry> telemetry,
            Function<P, C> context, Function<P, AuditTarget> audit)
    {
    }

    /**
     * Creates the CLI.
     *
     * @param stage    what the stage is
     * @param commands its commands
     */
    public AdminCli(Stage<P, C> stage, List<AdminCommand<C>> commands)
    {
        this.stage = stage;
        for (AdminCommand<C> command : commands)
        {
            this.commands.put(command.name(), command);
        }
        List<AdminCommand<AuditTarget>> common =
                new ArrayList<>(AuditCommands.all());
        common.addAll(ControlStateCommands.all());
        for (AdminCommand<AuditTarget> command : common)
        {
            this.auditCommands.put(command.name(), command);
        }
        for (AdminCommand<SupportTarget> command : SupportCommands.all())
        {
            this.supportCommands.put(command.name(), command);
        }
    }

    /**
     * What the stage is.
     *
     * @return it
     */
    public Stage<P, C> stage()
    {
        return stage;
    }

    /**
     * One of the stage's commands, as an operation the control API can
     * serve (CONTROL-API-DESIGN.md §3).
     *
     * @param name the command's name, such as {@code stuck}
     * @return it; empty if the stage has no such command, or it isn't an
     *         operation yet
     */
    public Optional<CliOperation<?, ?, ?>> operation(String name)
    {
        AdminCommand<?> command = command(name);
        return command instanceof CliOperation<?, ?, ?> operation
                ? Optional.of(operation) : Optional.empty();
    }

    /**
     * Opens what a command reads from: the stage's context, or for the
     * audit journal's commands, the journal. Nothing is connected until
     * the command reads.
     *
     * @param name     the command's name
     * @param settings the stage's settings
     * @return what it reads from, to close after the command
     */
    public AutoCloseable open(String name, P settings)
    {
        return open(name, settings, Map.of(), null);
    }

    /**
     * Opens what a command reads from, as {@link #open(String, Object)}
     * does; a support command's reads the settings in force too, and the
     * control API's recent operations.
     *
     * @param name       the command's name
     * @param settings   the stage's settings
     * @param effective  the settings in force, by canonical name
     * @param operations the control API's recent operations; null for none
     * @return what it reads from, to close after the command
     */
    public AutoCloseable open(String name, P settings,
            Map<String, String> effective,
            Callable<List<Map<String, Object>>> operations)
    {
        if (auditCommands.containsKey(name))
        {
            return stage.audit().apply(settings);
        }
        if (supportCommands.containsKey(name))
        {
            C context = stage.context().apply(settings);
            return new SupportTarget(stage.service(), build(),
                    effective, stage.audit().apply(settings), context,
                    status(context), operations);
        }
        return stage.context().apply(settings);
    }

    /**
     * A command by name: the stage's own, or one every stage has.
     *
     * @param name its name
     * @return it; null if there is none
     */
    private AdminCommand<?> command(String name)
    {
        if (commands.containsKey(name))
        {
            return commands.get(name);
        }
        return auditCommands.containsKey(name) ? auditCommands.get(name)
                : supportCommands.get(name);
    }

    /**
     * The stage's build, as its configuration's class finds it.
     *
     * @return it
     */
    private String build()
    {
        return StageBuild.identity(stage.configuration());
    }

    /**
     * Reads the stage's {@code status} answer, for the support bundle.
     *
     * @param context the stage's context
     * @return reads it; null if the stage has no {@code status}
     */
    @SuppressWarnings("unchecked")
    private Callable<Map<String, Object>> status(C context)
    {
        AdminCommand<C> command = commands.get("status");
        if (!(command instanceof CliOperation<?, ?, ?> any)
                || !(command instanceof Answering<?> answers))
        {
            return null;
        }
        CliOperation<C, Object, Object> status =
                (CliOperation<C, Object, Object>) any;
        Answering<Object> answering = (Answering<Object>) answers;
        return () ->
        {
            Object request = status.bind(AdminArgs.parse(List.of(
                    status.name()), status.flags()), context);
            AuditRecord audit = new AuditRecord(SupportCommands.READER);
            return answering.answer(status.run(request, context,
                    new Invocation(Caller.cli(audit.operator()), audit,
                            CliOperation.sink(new PrintStream(
                                    OutputStream.nullOutputStream())))));
        };
    }

    /**
     * Runs a command.
     *
     * @param args the command and its options, after {@code admin}
     * @param out  where results go
     * @param err  where errors and usage go
     * @param env  the environment
     * @return the exit status: 0 done, 1 failed, 2 usage error
     */
    public int run(List<String> args, PrintStream out, PrintStream err,
            Map<String, String> env)
    {
        AdminArgs parsed;
        AdminCommand<?> command;
        String operator;
        try
        {
            if (args.isEmpty() || args.getFirst().equals("help")
                    || args.getFirst().equals("--help"))
            {
                out.println(usage());
                return args.isEmpty() ? 2 : 0;
            }
            command = command(args.getFirst());
            if (command == null)
            {
                throw new AdminArgs.UsageException(
                        "Unknown command: " + args.getFirst());
            }
            parsed = AdminArgs.parse(args, command.flags());
            Set<String> allowed = new HashSet<>(command.options());
            allowed.addAll(command.flags());
            allowed.add(OPERATOR_OPTION);
            allowed.add(BREAK_GLASS_OPTION);
            parsed.allowOnly(allowed);
            Optional<String> breakGlass = parsed.option(BREAK_GLASS_OPTION);
            if (breakGlass.isPresent()
                    && !REASON.matcher(breakGlass.get()).matches())
            {
                throw new AdminArgs.UsageException("--" + BREAK_GLASS_OPTION
                        + " must give a reason: letters, digits, spaces and"
                        + " . , : _ # / -, up to 200");
            }
            operator = parsed.option(OPERATOR_OPTION)
                    .orElse(env.get(OPERATOR_ENV));
            if (operator == null || !OPERATOR.matcher(operator).matches())
            {
                throw new AdminArgs.UsageException("--" + OPERATOR_OPTION
                        + " or $" + OPERATOR_ENV
                        + " must name who is running this (letters, digits,"
                        + " . _ @ + -), for the audit trail");
            }
        }
        catch (AdminArgs.UsageException failure)
        {
            err.println("error: " + failure.getMessage());
            err.println();
            err.println(usage());
            return 2;
        }

        Optional<String> tooBig = MemoryRoom.refusal();
        if (tooBig.isPresent())
        {
            err.println("error: " + tooBig.get());
            return 1;
        }

        AuditRecord audit = new AuditRecord(operator);
        String event = "admin." + command.name().replace('-', '_');
        try (ConfigurableApplicationContext spring =
                        configuration(parsed.configArgs());
                AdminTelemetry telemetry = AdminTelemetry.install(
                        stage.telemetry().apply(settings(spring)),
                        stage.service());
                AuditTarget target = stage.audit().apply(settings(spring));
                AuditJournals.Opened journal = journal(command, target,
                        stage.telemetry().apply(settings(spring)), err);
                C context = stage.context().apply(settings(spring)))
        {
            if (journal == null)
            {
                return 1;
            }
            Map<String, String> effective = ComplianceConfiguration
                    .settings(spring.getEnvironment());
            parsed = parsed.withBoundary(effective);
            try
            {
                if (needsFourEyes(command, parsed, context, target)
                        && !ComplianceRules.cliFourEyesAllowed(
                                spring.getEnvironment()::getProperty))
                {
                    Telemetry.get().auditWarn(event, audit.fields()
                            .with(Attr.DECISION, "needs-approval")
                            .with(Attr.RESULT, "refused"));
                    err.println("error: " + command.name() + " needs a"
                            + " second person's approval, which the CLI"
                            + " can't prove: ask for it through the control"
                            + " API, or waive "
                            + ComplianceRules.WAIVE + "cli-four-eyes with"
                            + " a reason");
                    return 1;
                }
                if (ComplianceRules.cliRestricted(
                        spring.getEnvironment()::getProperty)
                        && !viewsOnly(command, parsed, context, target))
                {
                    Optional<String> reason =
                            parsed.option(BREAK_GLASS_OPTION);
                    if (reason.isEmpty())
                    {
                        Telemetry.get().auditWarn(event, audit.fields()
                                .with(Attr.DECISION, "needs-break-glass")
                                .with(Attr.RESULT, "refused"));
                        err.println("error: " + command.name() + " needs"
                                + " a permission the CLI can't check: run"
                                + " it through the control API, or, if"
                                + " that can't be reached, give --"
                                + BREAK_GLASS_OPTION + " <reason>, which is"
                                + " audited for review");
                        return 1;
                    }
                    audit.add(Attr.DECISION, "break-glass");
                    audit.add(Attr.ACTION_REASON, reason.get());
                    // For review at once; the command's own event, with
                    // the same decision and reason, follows it.
                    Telemetry.get().auditWarn("admin.break_glass",
                            audit.fields());
                }
                run(command, parsed, context, target, audit, out,
                        effective);
                Telemetry.get().audit(event,
                        audit.fields().with(Attr.RESULT, "ok"));
                return 0;
            }
            catch (AdminArgs.UsageException failure)
            {
                err.println("error: " + failure.getMessage());
                return 2;
            }
            catch (Exception failure)
            {
                Telemetry.get().auditWarn(event, audit.fields()
                        .with(Attr.RESULT, "failed")
                        .with(Attr.REASON,
                                failure.getClass().getSimpleName()));
                if (!(failure instanceof StatusParts.Unavailable))
                {
                    err.println("error: " + failure.getClass().getSimpleName()
                            + ": " + failure.getMessage());
                }
                return 1;
            }
        }
        catch (Exception failure)
        {
            err.println("error: could not load the configuration: "
                    + failure.getClass().getSimpleName() + ": "
                    + failure.getMessage());
            return 1;
        }
    }

    /**
     * Opens the audit journal for a command's run. If it can't be opened,
     * as when the database is down, a command that only reads runs all
     * the same, audited in the console log and export only, with a
     * warning; any other is refused.
     *
     * @param command   the command
     * @param target    where the stage's journal is
     * @param telemetry the stage's telemetry settings
     * @param err       where the warning or error goes
     * @return the journal, or one that keeps nothing; null to refuse
     */
    private static AuditJournals.Opened journal(AdminCommand<?> command,
            AuditTarget target, CommonSettings.Telemetry telemetry,
            PrintStream err)
    {
        try
        {
            return AuditJournals.start(target.lease(), telemetry,
                    target.tables(), target.source() + "/admin", null, false);
        }
        catch (RuntimeException failure)
        {
            if (command.readsOnly())
            {
                err.println("warning: the audit journal can't be written ("
                        + failure.getClass().getSimpleName() + "); this run"
                        + " is audited in the console log and export only");
                return AuditJournals.none();
            }
            err.println("error: the audit journal can't be written ("
                    + failure.getClass().getSimpleName() + "), so this"
                    + " command, which acts or reads PHI, doesn't run");
            return null;
        }
    }

    /**
     * Runs a command with what it reads from: the stage's context, or for
     * the audit journal's commands, the journal.
     *
     * @param command   the command
     * @param arguments its options
     * @param context   the stage's context
     * @param target    the stage's audit journal
     * @param audit     the audit event
     * @param out       where results go
     * @param effective the settings in force, for a support command
     * @throws Exception if the command fails
     */
    @SuppressWarnings("unchecked")
    private void run(AdminCommand<?> command, AdminArgs arguments, C context,
            AuditTarget target, AuditRecord audit, PrintStream out,
            Map<String, String> effective)
            throws Exception
    {
        if (auditCommands.containsValue(command))
        {
            ((AdminCommand<AuditTarget>) command).run(arguments, target,
                    audit, out);
        }
        else if (supportCommands.containsValue(command))
        {
            // Not closed here: the journal and the context are the run's.
            SupportTarget support = new SupportTarget(stage.service(),
                    build(), effective, target, context, status(context),
                    null);
            ((AdminCommand<SupportTarget>) command).run(arguments, support,
                    audit, out);
        }
        else
        {
            ((AdminCommand<C>) command).run(arguments, context, audit, out);
        }
    }

    /**
     * Whether a command, as asked, needs a second person's approval
     * (CONTROL-API-DESIGN.md §6), which the CLI can't prove. Binding reads
     * nothing but its options, so it is bound again when it runs.
     *
     * @param command   the command
     * @param arguments its options
     * @param context   the stage's context
     * @param target    the stage's audit journal
     * @return true if it needs four eyes
     */
    @SuppressWarnings("unchecked")
    private boolean needsFourEyes(AdminCommand<?> command,
            AdminArgs arguments, C context, AuditTarget target)
    {
        if (!(command instanceof CliOperation<?, ?, ?> any)
                || supportCommands.containsValue(command))
        {
            return false;
        }
        CliOperation<Object, Object, Object> operation =
                (CliOperation<Object, Object, Object>) any;
        Object request = operation.bind(arguments,
                auditCommands.containsValue(command) ? target : context);
        return operation.approval(request) == Operation.Approval.FOUR_EYES;
    }

    /**
     * Whether a command, as asked, only views the stage's state: it reads
     * no PHI and changes nothing, and needs no permission but
     * {@code pipeline.view}. The restricted CLI runs only these without a
     * break-glass.
     *
     * @param command   the command
     * @param arguments its options
     * @param context   the stage's context
     * @param target    the stage's audit journal
     * @return true if it only views
     */
    @SuppressWarnings("unchecked")
    private boolean viewsOnly(AdminCommand<?> command, AdminArgs arguments,
            C context, AuditTarget target)
    {
        if (!command.readsOnly()
                || !(command instanceof CliOperation<?, ?, ?> any))
        {
            return false;
        }
        CliOperation<Object, Object, Object> operation =
                (CliOperation<Object, Object, Object>) any;
        if (supportCommands.containsValue(command))
        {
            return operation.permission() == Permission.PIPELINE_VIEW;
        }
        Object request = operation.bind(arguments,
                auditCommands.containsValue(command) ? target : context);
        return operation.permissions(request)
                .equals(Set.of(Permission.PIPELINE_VIEW));
    }

    /**
     * The stage's settings, from the configuration.
     *
     * @param spring the configuration
     * @return the settings
     */
    private P settings(ConfigurableApplicationContext spring)
    {
        return spring.getBean(stage.settings());
    }

    /**
     * The stage's configuration, bound exactly as the stage binds it, in a
     * context that contains nothing else. Logging is quiet apart from audit
     * events, so command output stays readable.
     *
     * @param configArgs the {@code --a.b=c} overrides
     * @return the running context
     */
    private ConfigurableApplicationContext configuration(
            List<String> configArgs)
    {
        SpringApplication application =
                new SpringApplication(stage.configuration());
        application.setWebApplicationType(WebApplicationType.NONE);
        application.setBannerMode(Banner.Mode.OFF);
        application.setLogStartupInfo(false);
        application.setRegisterShutdownHook(false);
        application.setDefaultProperties(Map.of(
                "logging.level.root", "WARN",
                "logging.level.sdh.audit", "INFO",
                // Hadoop warns that its native library is missing, which is
                // expected and harmless here.
                "logging.level.org.apache.hadoop", "ERROR"));
        return application.run(configArgs.toArray(String[]::new));
    }

    /**
     * The usage text of every command.
     *
     * @return the text
     */
    public String usage()
    {
        List<String> parts = new ArrayList<>();
        parts.add("usage: java -jar " + stage.jar() + " admin <command>"
                + " [options] [--sdh.some.setting=value ...]\n"
                + "Requires --" + OPERATOR_OPTION + " <name> or $"
                + OPERATOR_ENV
                + " (who is running it; recorded in the audit event).\n"
                + "Under the hipaa profile only commands that view the"
                + " stage's state run; any other needs --"
                + BREAK_GLASS_OPTION + " <reason>,\naudited for review:"
                + " use the control API instead where it can be reached.\n"
                + "Uses the stage's configuration; --a.b=c arguments"
                + " override it.");
        commands.values().forEach(command -> parts.add(command.usage()));
        auditCommands.values()
                .forEach(command -> parts.add(command.usage()));
        supportCommands.values()
                .forEach(command -> parts.add(command.usage()));
        return String.join("\n\n", parts);
    }
}
