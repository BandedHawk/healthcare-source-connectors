/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.control;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.yaml.snakeyaml.Yaml;

/**
 * The control API's OpenAPI description lists every route the API serves,
 * with its method, so a client checked against it (the control harness's
 * contract) finds each one.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class ControlOpenApiTest
{

    /** Creates the test. */
    ControlOpenApiTest()
    {
    }

    /**
     * Each route is a path of the description, with its method.
     *
     * @throws Exception if the description can't be read
     */
    @Test
    @SuppressWarnings("unchecked")
    void describesEveryRoute() throws Exception
    {
        Map<String, Object> paths;
        try (InputStream spec = getClass().getClassLoader()
                .getResourceAsStream("control/openapi-v1.yaml"))
        {
            Map<String, Object> description = new Yaml().load(spec);
            paths = (Map<String, Object>) description.get("paths");
        }
        List<String> missing = new ArrayList<>();
        for (ControlRoute route : ControlRoute.all())
        {
            String path = route.path().substring(
                    ControlRoute.PREFIX.length());
            Object listed = paths.get(path);
            if (!(listed instanceof Map<?, ?> methods)
                    || !methods.containsKey(route.method()
                            .toLowerCase(Locale.ROOT)))
            {
                missing.add(route.key());
            }
        }
        assertThat(missing).as("routes the description doesn't list")
                .isEmpty();
    }
}
