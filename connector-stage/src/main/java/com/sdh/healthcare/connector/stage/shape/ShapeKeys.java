/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.shape;

import java.util.regex.Pattern;

/**
 * How a key, or an element's name, appears in a path of a tier 0 view
 * (DEBUG-ACCESS.md §5.1): as written when it looks like a name, else by its
 * form, since a key can be data (a CSV header holding a value, say).
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class ShapeKeys
{

    /** A key that looks like a name, and is shown. */
    private static final Pattern NAME = Pattern.compile(
            "[A-Za-z_$@#][A-Za-z0-9_$@#:.\\-]{0,63}");

    /** Not instantiated. */
    private ShapeKeys()
    {
    }

    /**
     * A key as a path shows it.
     *
     * @param key the key
     * @return the key, if it looks like a name; else its form in angle
     *         brackets
     */
    public static String shown(String key)
    {
        if (NAME.matcher(key).matches())
        {
            return key;
        }
        ValueForm form = ValueForm.of(key);
        return "⟨" + (form.form() == null ? "length " + form.length()
                : form.form()) + "⟩";
    }
}
