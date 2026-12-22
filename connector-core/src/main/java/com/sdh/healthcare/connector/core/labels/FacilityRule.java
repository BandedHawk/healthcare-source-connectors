/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.labels;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Where a set's output says which facility a record is from
 * (DS4P-TAGGING.md T3, §5.2), as its manifest's {@code facility} field
 * names it. The facility is told from the mapped output, not the source,
 * so a rule works for any format a set maps; it is an organization's
 * identifiers, matched against a configured facility's system and value
 * exactly.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public enum FacilityRule
{

    /**
     * The Organization the Composition's {@code custodian} references;
     * else, if it has no identifier, the organizations of the
     * Composition's authors: an Organization, a PractitionerRole's
     * {@code organization} or a Device's {@code owner}. The US Core set's
     * rule: a C-CDA document's custodian is the organization keeping it.
     */
    CUSTODIAN("custodian"),

    /**
     * The Organization each Patient's {@code managingOrganization}
     * references: in FHIR, the custodian of the patient's record. The
     * rule for a set with no Composition, such as a CSV kit set, which
     * maps a facility column to it.
     */
    MANAGING_ORGANIZATION("managing-organization");

    /** A FHIR resource's type. */
    private static final String RESOURCE_TYPE = "resourceType";

    /** The manifest's name of the rule. */
    private final String manifestName;

    /**
     * A rule.
     *
     * @param manifestName the manifest's name of it
     */
    FacilityRule(String manifestName)
    {
        this.manifestName = manifestName;
    }

    /**
     * An organization's identifier, as a facility is matched on.
     *
     * @param system its system
     * @param value  its value
     */
    public record Identifier(String system, String value)
    {
    }

    /**
     * The manifest's name of the rule.
     *
     * @return the name, such as {@code custodian}
     */
    public String manifestName()
    {
        return manifestName;
    }

    /**
     * The rule a manifest names.
     *
     * @param name the manifest's {@code facility} field; null for none
     * @return the rule; null if none is named
     * @throws IllegalArgumentException if the name is no rule's
     */
    public static FacilityRule of(String name)
    {
        if (name == null)
        {
            return null;
        }
        for (FacilityRule rule : values())
        {
            if (rule.manifestName.equals(name))
            {
                return rule;
            }
        }
        throw new IllegalArgumentException("No facility rule of that name");
    }

    /**
     * The identifiers of the organization an output says the record is
     * from, by the rule.
     *
     * @param root the output: a Bundle, or one resource
     * @return the identifiers, each with a system and a value; empty if
     *         the output doesn't say
     */
    public Set<Identifier> identifiers(ObjectNode root)
    {
        Resolver resolver = new Resolver(root);
        Set<Identifier> found = new LinkedHashSet<>();
        if (this == CUSTODIAN)
        {
            for (ObjectNode composition : resolver.ofType("Composition"))
            {
                found.addAll(organization(resolver,
                        resolver.resolve(composition.get("custodian"))));
            }
            if (found.isEmpty())
            {
                for (ObjectNode composition : resolver.ofType("Composition"))
                {
                    JsonNode authors = composition.get("author");
                    if (authors != null && authors.isArray())
                    {
                        for (JsonNode author : authors)
                        {
                            found.addAll(organization(resolver,
                                    resolver.resolve(author)));
                        }
                    }
                }
            }
        }
        else
        {
            for (ObjectNode patient : resolver.ofType("Patient"))
            {
                found.addAll(organization(resolver,
                        resolver.resolve(patient.get(
                                "managingOrganization"))));
            }
        }
        return found;
    }

    /**
     * The identifiers of the organization a resource stands for: an
     * Organization's own, a PractitionerRole's organization's or a
     * Device's owner's.
     *
     * @param resolver finds what references point to
     * @param resource the resource; null for none
     * @return the identifiers
     */
    private static Set<Identifier> organization(Resolver resolver,
            ObjectNode resource)
    {
        if (resource == null)
        {
            return Set.of();
        }
        String type = text(resource.get(RESOURCE_TYPE));
        if ("PractitionerRole".equals(type))
        {
            return identifiersOf(resolver.resolve(
                    resource.get("organization")), "Organization");
        }
        if ("Device".equals(type))
        {
            return identifiersOf(resolver.resolve(resource.get("owner")),
                    "Organization");
        }
        return identifiersOf(resource, "Organization");
    }

    /**
     * A resource's identifiers that have both a system and a value.
     *
     * @param resource the resource; null for none
     * @param type     the type it must be
     * @return the identifiers; empty if it isn't of the type
     */
    private static Set<Identifier> identifiersOf(ObjectNode resource,
            String type)
    {
        Set<Identifier> found = new LinkedHashSet<>();
        if (resource == null || !type.equals(text(resource.get(
                RESOURCE_TYPE))))
        {
            return found;
        }
        JsonNode identifiers = resource.get("identifier");
        if (identifiers != null && identifiers.isArray())
        {
            for (JsonNode identifier : identifiers)
            {
                String system = text(identifier.get("system"));
                String value = text(identifier.get("value"));
                if (system != null && value != null)
                {
                    found.add(new Identifier(system, value));
                }
            }
        }
        return found;
    }

    /**
     * A node's text.
     *
     * @param node the node; null or another kind gives null
     * @return its text; null if it isn't text
     */
    private static String text(JsonNode node)
    {
        return node == null || !node.isTextual() ? null : node.asText();
    }

    /**
     * Finds the resources of an output, and what a reference in it points
     * to: an entry by its {@code fullUrl}, or by {@code <type>/<id>}, or a
     * contained resource by {@code #<id>}.
     */
    private static final class Resolver
    {

        /** Every resource, in order. */
        private final List<ObjectNode> resources = new ArrayList<>();

        /** The resources by full URL and by {@code <type>/<id>}. */
        private final Map<String, ObjectNode> byReference = new HashMap<>();

        /**
         * Indexes an output.
         *
         * @param root the output: a Bundle, or one resource
         */
        Resolver(ObjectNode root)
        {
            if ("Bundle".equals(text(root.get(RESOURCE_TYPE))))
            {
                JsonNode entries = root.get("entry");
                if (entries != null && entries.isArray())
                {
                    for (JsonNode entry : entries)
                    {
                        if (entry.get("resource") instanceof ObjectNode
                                resource)
                        {
                            add(resource, text(entry.get("fullUrl")));
                        }
                    }
                }
            }
            else
            {
                add(root, null);
            }
        }

        /**
         * Indexes a resource, and those it contains.
         *
         * @param resource the resource
         * @param fullUrl  its entry's full URL; null for none
         */
        private void add(ObjectNode resource, String fullUrl)
        {
            resources.add(resource);
            if (fullUrl != null)
            {
                byReference.putIfAbsent(fullUrl, resource);
            }
            String type = text(resource.get(RESOURCE_TYPE));
            String id = text(resource.get("id"));
            if (type != null && id != null)
            {
                byReference.putIfAbsent(type + "/" + id, resource);
            }
            JsonNode contained = resource.get("contained");
            if (contained != null && contained.isArray())
            {
                for (JsonNode inner : contained)
                {
                    String innerId = text(inner.get("id"));
                    if (inner instanceof ObjectNode object && innerId != null)
                    {
                        byReference.putIfAbsent("#" + innerId, object);
                    }
                }
            }
        }

        /**
         * The resources of a type.
         *
         * @param type the type
         * @return them, in order
         */
        List<ObjectNode> ofType(String type)
        {
            List<ObjectNode> found = new ArrayList<>();
            for (ObjectNode resource : resources)
            {
                if (type.equals(text(resource.get(RESOURCE_TYPE))))
                {
                    found.add(resource);
                }
            }
            return found;
        }

        /**
         * What a FHIR Reference points to in the output.
         *
         * @param reference the Reference; null for none
         * @return the resource; null if it points to none in the output
         */
        ObjectNode resolve(JsonNode reference)
        {
            String target = reference == null ? null
                    : text(reference.get("reference"));
            return target == null ? null : byReference.get(target);
        }
    }
}
