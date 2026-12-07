/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.shape;

import com.ctc.wstx.stax.WstxInputFactory;
import java.io.ByteArrayInputStream;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Set;
import javax.xml.stream.Location;
import javax.xml.stream.XMLInputFactory;
import javax.xml.stream.XMLStreamConstants;
import javax.xml.stream.XMLStreamException;
import javax.xml.stream.XMLStreamReader;

/**
 * Reads an XML record into its tier 0 view: each element's path, each
 * attribute's ({@code /@name}), each run of text's ({@code /#text}) and
 * comment's ({@code /#comment}, counted only), and the forms of the values.
 * <p>
 * The parser is set up as the converter's is (no DTDs, no external
 * entities), and reads the record as bytes, so its encoding declaration is
 * honoured. A record that isn't well formed gives the paths read up to
 * where it stopped, and that place.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
final class XmlShape
{

    /** The parser factory, configured once: it is thread safe. */
    private static final XMLInputFactory FACTORY = factory();

    /** The feature a run of text read from a CDATA section has. */
    private static final Set<String> CDATA = Set.of("cdata");

    /** Not instantiated. */
    private XmlShape()
    {
    }

    /**
     * Reads a record.
     *
     * @param content the record
     * @param report  where its view is built
     */
    static void read(byte[] content, ShapeReport report)
    {
        // The open elements' paths, and their local names.
        Deque<String> paths = new ArrayDeque<>();
        Deque<String> names = new ArrayDeque<>();
        StringBuilder text = new StringBuilder();
        boolean cdata = false;
        XMLStreamReader reader = null;
        try
        {
            reader = FACTORY.createXMLStreamReader(
                    new ByteArrayInputStream(content));
            while (reader.hasNext())
            {
                int event = reader.next();
                switch (event)
                {
                    case XMLStreamConstants.START_ELEMENT ->
                    {
                        flush(report, paths, names, text, cdata);
                        cdata = false;
                        String path = paths.isEmpty() ? "" : paths.peek();
                        path += "/" + name(reader.getPrefix(),
                                reader.getLocalName());
                        String local = reader.getLocalName();
                        paths.push(path);
                        names.push(local);
                        report.element(path);
                        for (int index = 0;
                                index < reader.getAttributeCount(); index++)
                        {
                            String attribute = name(
                                    reader.getAttributePrefix(index),
                                    reader.getAttributeLocalName(index));
                            report.value(path + "/@" + attribute, local,
                                    attribute,
                                    reader.getAttributeValue(index),
                                    Set.of());
                        }
                    }
                    case XMLStreamConstants.END_ELEMENT ->
                    {
                        flush(report, paths, names, text, cdata);
                        cdata = false;
                        paths.pop();
                        names.pop();
                    }
                    case XMLStreamConstants.CHARACTERS,
                            XMLStreamConstants.SPACE ->
                        text.append(reader.getText());
                    case XMLStreamConstants.CDATA ->
                    {
                        text.append(reader.getText());
                        cdata = true;
                    }
                    case XMLStreamConstants.COMMENT ->
                        report.element((paths.isEmpty() ? ""
                                : paths.peek()) + "/#comment");
                    default ->
                    {
                        // Processing instructions, the DTD's declaration
                        // (not read) and the document's ends say nothing
                        // of its shape.
                    }
                }
            }
        }
        catch (XMLStreamException unreadable)
        {
            Location location = unreadable.getLocation();
            report.parseError(new ShapeReport.ParseError(
                    location == null ? 0 : location.getLineNumber(),
                    location == null ? 0 : location.getColumnNumber(),
                    unreadable.getClass().getSimpleName()));
        }
        finally
        {
            text.setLength(0);
            close(reader);
        }
    }

    /**
     * Counts the run of text read so far, if it isn't only the layout's
     * white space, and starts the next.
     *
     * @param report the view
     * @param paths  the open elements' paths
     * @param names  their local names
     * @param text   the run
     * @param cdata  whether any of it came from a CDATA section
     */
    private static void flush(ShapeReport report, Deque<String> paths,
            Deque<String> names, StringBuilder text, boolean cdata)
    {
        if (!text.isEmpty() && !paths.isEmpty()
                && !text.toString().isBlank())
        {
            report.value(paths.peek() + "/#text", names.peek(), null,
                    text.toString(), cdata ? CDATA : Set.of());
        }
        text.setLength(0);
    }

    /**
     * A name as the document writes it.
     *
     * @param prefix its namespace prefix; null or empty for none
     * @param local  its local name
     * @return {@code prefix:local}, or the local name
     */
    private static String name(String prefix, String local)
    {
        return prefix == null || prefix.isEmpty() ? local
                : prefix + ":" + local;
    }

    /**
     * Closes a reader, if there is one.
     *
     * @param reader the reader; may be null
     */
    private static void close(XMLStreamReader reader)
    {
        if (reader == null)
        {
            return;
        }
        try
        {
            reader.close();
        }
        catch (XMLStreamException ignored)
        {
            // Nothing is held open but the array the record is in.
        }
    }

    /**
     * The parser factory: namespace aware, with DTDs and external entities
     * off, as the converter's.
     *
     * @return the factory
     */
    private static XMLInputFactory factory()
    {
        XMLInputFactory factory = new WstxInputFactory();
        factory.setProperty(XMLInputFactory.IS_NAMESPACE_AWARE, true);
        factory.setProperty(XMLInputFactory.SUPPORT_DTD, false);
        factory.setProperty(XMLInputFactory.IS_SUPPORTING_EXTERNAL_ENTITIES,
                false);
        factory.setProperty(XMLInputFactory.IS_COALESCING, false);
        return factory;
    }
}
