/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.harness;

import java.net.URI;
import java.security.KeyPair;
import java.time.Duration;
import java.time.LocalDate;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import javax.net.ssl.SSLContext;

/**
 * What a scenario runs against (CONTROL-API-DESIGN.md §14): a pipeline
 * with each stage's control API, its intake, the services it depends on
 * and a way to cut each of them off. The scenarios are written once
 * against this; each level (Testcontainers, the sandbox, AWS) is a target.
 *
 * <p>Its control APIs trust the test issuer's tokens, and map each
 * permission to the role of the same name ({@link #permissions()}).
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public interface Target extends AutoCloseable
{

    /** The landing node, as {@link #stages()} names it. */
    String LANDING = "landing";

    /** The split stage. */
    String SPLIT = "split";

    /** The convert stage. */
    String CONVERT = "convert";

    /** A service a pipeline depends on, which a scenario may cut off. */
    enum Dependency
    {
        /** Postgres: leases, registries, the catalog, the journal. */
        DATABASE,
        /** The broker between the stages. */
        BROKER,
        /** The object store under the tables. */
        STORE,
        /** The key service holding the KEKs and signing keys. */
        KMS
    }

    /**
     * The control API's permissions, each granted to the role of its own
     * name: what every target sets {@code sdh.control.permissions} to.
     *
     * @return the permissions, with the roles holding each
     */
    static Map<String, List<String>> permissions()
    {
        Map<String, List<String>> permissions = new LinkedHashMap<>();
        for (String permission : List.of("pipeline.view",
                "pipeline.operate", "data.shape", "phi.export",
                "phi.break-glass", "audit.read", "audit.admin", "keys.admin",
                "data.admin", "debug.request", "debug.approve", "phi.debug",
                "accounting.acknowledge", "accounting.deliver",
                "restriction.override", "restriction.review",
                "consent.manage"))
        {
            permissions.put(permission, List.of(permission));
        }
        return permissions;
    }

    /**
     * The target's name, as {@code scripts/harness.sh} takes it.
     *
     * @return the name
     */
    String name();

    /**
     * The pipeline's stages, in the order items pass through them.
     *
     * @return their names, {@link #LANDING} first
     */
    List<String> stages();

    /**
     * A stage's control API.
     *
     * @param stage the stage
     * @return its base URI, ending {@code /api/v1}
     */
    URI control(String stage);

    /**
     * Trusts the control APIs' and the intake's server certificates.
     *
     * @return the context, for the client
     */
    SSLContext trust();

    /**
     * The issuer whose tokens the control APIs trust.
     *
     * @return the issuer
     */
    TestIssuer issuer();

    /**
     * Pushes an item to the pipeline's intake, as its listed producer.
     *
     * @param body    the item's bytes
     * @param headers the request's headers, such as {@code Replaces}
     * @return the intake's answer
     * @throws Exception if the intake can't be reached
     */
    default Reply push(byte[] body, Map<String, String> headers)
            throws Exception
    {
        return pushTo("items", body, headers);
    }

    /**
     * Sends a request to the pipeline's intake, as its listed producer: a
     * push, to {@code items}, or the close of a producer's batch, to
     * {@code batches/<batch>/close} (PIPELINE-ACCOUNTING.md §14).
     *
     * @param resource the path under {@code /intakes/<intake>/}
     * @param body     the request's bytes
     * @param headers  the request's headers
     * @return the intake's answer
     * @throws Exception if the intake can't be reached
     */
    Reply pushTo(String resource, byte[] body, Map<String, String> headers)
            throws Exception;

    /**
     * Cuts a service off from the pipeline, as an outage would: its
     * clients' connections hang or fail until {@link #restore}.
     *
     * @param dependency the service
     * @throws Exception if it can't be cut off
     */
    void cut(Dependency dependency) throws Exception;

    /**
     * Brings a service back.
     *
     * @param dependency the service
     * @throws Exception if it can't be brought back
     */
    void restore(Dependency dependency) throws Exception;

    /**
     * Stops a stage's workers and starts them again, as a rollout would.
     *
     * @param stage the stage
     * @return whether they started; false if they refused to
     * @throws Exception if they can't be stopped or started
     */
    boolean restartWorkers(String stage) throws Exception;

    /**
     * Kills a stage's workers at once, as a lost node would, with no
     * shutdown: whatever they held is left part-way, their claims and
     * leases held until they expire. Their replacements start as they
     * would after a crash.
     *
     * @param stage the stage
     * @throws Exception if they can't be killed, or their replacements
     *                   don't start
     */
    void kill(String stage) throws Exception;

    /**
     * The KEK a stage's data is wrapped with at the start.
     *
     * @param stage the stage
     * @return its reference
     */
    String kek(String stage);

    /**
     * Another KEK a stage may rotate to.
     *
     * @param stage the stage
     * @return its reference
     */
    String otherKek(String stage);

    /**
     * Every secret value the target configured: passwords, tokens and
     * passphrases, so a scenario can check none is ever answered.
     *
     * @return the values
     */
    Set<String> secrets();

    /**
     * The objects under a stage's tables, as the store lists them, its
     * control log left out ({@link #notControlLog}).
     *
     * @param stage the stage
     * @return their keys; empty once erased
     * @throws Exception if the store can't be listed
     */
    List<String> stored(String stage) throws Exception;

    /**
     * Whether an object is not the stage's control log, which outlasts an
     * erasure (DESIGN.md §18.6): it holds IDs and times, no PHI, so that a
     * restore after the erasure erases again.
     *
     * @param key the object's key
     * @return true unless it is under {@code _control/}
     */
    static boolean notControlLog(String key)
    {
        return !key.contains("/_control/");
    }

    /**
     * Whether the target's pipeline counts one-minute accounting periods
     * on its own, every 15 seconds, and closes them at the landing node
     * with an accounting key (PIPELINE-ACCOUNTING.md §12), so that a
     * period closes within a scenario.
     *
     * @return false unless it does
     */
    default boolean closesPeriods()
    {
        return false;
    }

    /**
     * Whether the target can take its database back to an earlier point,
     * for the restore scenario (DESIGN.md §18): its store keeps object
     * versions, and its database can be backed up while the pipeline runs
     * and restored while its workers are stopped.
     *
     * @return false unless it can
     */
    default boolean restores()
    {
        return false;
    }

    /**
     * The producer's key pair, whose public half the split and convert
     * stages pin as {@code sdh.results.recipient}, for the failures
     * scenario to open the producer's failure report as the producer would
     * (STAGES.md §15.9, 4e); empty where the target pins none, and the
     * report is then left untried.
     *
     * @return the key pair
     */
    default Optional<KeyPair> producerKey()
    {
        return Optional.empty();
    }

    /**
     * Whether the harness can reach the convert stage's silver table, to
     * age an item's rows for the retention scenario ({@link AgedRows}).
     *
     * @return false unless it can
     */
    default boolean agesRows()
    {
        return false;
    }

    /**
     * Copies an item's rows in the convert stage's silver table into an
     * earlier day ({@link AgedRows#copyBack}).
     *
     * @param itemId the item
     * @param back   how far back
     * @return how many rows were copied
     * @throws Exception if the table can't be reached
     */
    default int ageRows(String itemId, Duration back) throws Exception
    {
        throw new UnsupportedOperationException(name() + " can't reach"
                + " the stages' tables");
    }

    /**
     * An item's rows in the convert stage's silver table, counted by the
     * UTC day they were written ({@link AgedRows#days}).
     *
     * @param itemId the item
     * @return the counts, by day
     * @throws Exception if the table can't be reached
     */
    default Map<LocalDate, Integer> rowDays(String itemId) throws Exception
    {
        throw new UnsupportedOperationException(name() + " can't reach"
                + " the stages' tables");
    }

    /**
     * Whether the stages after the landing node take up its purges, the
     * pipeline's ({@code sdh.maintenance.purges-from}): a database laid
     * out by deploy/reference/postgres.sql, the landing node's tables in a
     * schema of its own. Otherwise the retention scenario asks for the
     * purge at each stage.
     *
     * @return true if they do
     */
    default boolean pipelinePurges()
    {
        return true;
    }

    /**
     * Backs up the pipeline's database as it is now, in one consistent
     * cut, while the pipeline runs.
     *
     * @return the backup's name, for {@link #restoreDatabase}
     * @throws Exception if it can't be backed up
     */
    default String backUpDatabase() throws Exception
    {
        throw new UnsupportedOperationException(name() + " restores its"
                + " database through its own procedure");
    }

    /**
     * Restores the pipeline's database from a backup, as a new database,
     * with every stage's workers stopped; then starts the control APIs
     * again on it.
     *
     * @param backup the backup's name
     * @throws Exception if it can't be restored
     */
    default void restoreDatabase(String backup) throws Exception
    {
        throw new UnsupportedOperationException(name() + " restores its"
                + " database through its own procedure");
    }

    /**
     * Restores the pipeline's database from a backup, as
     * {@link #restoreDatabase} does, after the KEKs of every stage were
     * destroyed (a cryptographic erase): each control API is started again
     * and expected to refuse, its KEK not usable.
     *
     * @param backup the backup's name
     * @return the stages, or control APIs, that started all the same, or
     *         stopped for another reason; empty if each refused as it
     *         should
     * @throws Exception if it can't be restored
     */
    default List<String> restoreDatabaseKeysGone(String backup)
            throws Exception
    {
        throw new UnsupportedOperationException(name() + " restores its"
                + " database through its own procedure");
    }

    /**
     * Stops a stage's workers and leaves them stopped, their leases
     * released, until {@link #restartWorkers}.
     *
     * @param stage the stage
     * @throws Exception if they can't be stopped
     */
    default void stopWorkers(String stage) throws Exception
    {
        throw new UnsupportedOperationException(name() + " doesn't leave"
                + " workers stopped");
    }

    /**
     * Whether the target can delete an audit chain from a stage's
     * database, as someone with the database's rights could, for the
     * audit scenario to show the archive finds it.
     *
     * @return false unless it can
     */
    default boolean tampersAudit()
    {
        return false;
    }

    /**
     * Takes one audit chain of a stage that is no longer written (closed,
     * or its pod gone for two minutes), already wholly archived, out of
     * its database, and puts it back when closed.
     *
     * @param stage the stage
     * @return puts the chain back; null if there is no such chain
     * @throws Exception if the database can't be changed
     */
    default AutoCloseable hideAuditChain(String stage) throws Exception
    {
        throw new UnsupportedOperationException(name() + " doesn't change"
                + " the audit journal");
    }

    /**
     * Whether the target can destroy the pipeline's KEKs, as the key
     * custodians do at the end of a contract (RETENTION.md §4), for the
     * erasure scenario's rehearsal of a cryptographic erase. Only where
     * the keys are the harness's own and can be made again.
     *
     * @return false unless it can
     */
    default boolean destroysKeys()
    {
        return false;
    }

    /**
     * Destroys KEKs in the pipeline's KMS, for good: nothing wrapped with
     * them can be unwrapped again.
     *
     * @param keks the KEKs, by the references the stages name them by
     * @throws Exception if one can't be destroyed
     */
    default void destroyKeys(Collection<String> keks) throws Exception
    {
        throw new UnsupportedOperationException(name() + " leaves its"
                + " keys to its custodians");
    }
}
