package com.hmdm.rest.resource;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.nio.file.Path;
import javax.xml.parsers.DocumentBuilderFactory;
import org.junit.jupiter.api.Test;
import org.w3c.dom.Element;

class PathParameterFilterRegistrationTest {
    @Test
    void rejectsPathParametersBeforeGuiceAndJerseyForAllUrls() throws Exception {
        var factory = DocumentBuilderFactory.newInstance();
        factory.setNamespaceAware(true);
        var document = factory.newDocumentBuilder()
                .parse(Path.of("src/main/webapp/WEB-INF/web.xml").toFile());
        String namespace = "https://jakarta.ee/xml/ns/jakartaee";
        var mappings = document.getElementsByTagNameNS(namespace, "filter-mapping");
        String[] expectedOrder = {"PathParameterFilter", "guice-filter", "HMDMApplication"};
        assertEquals(expectedOrder.length, mappings.getLength());
        for (int i = 0; i < expectedOrder.length; i++) {
            var mapping = (Element) mappings.item(i);
            assertEquals(expectedOrder[i], mapping.getElementsByTagNameNS(namespace, "filter-name")
                    .item(0).getTextContent());
        }
        var firstMapping = (Element) mappings.item(0);
        assertEquals("/*", firstMapping.getElementsByTagNameNS(namespace, "url-pattern")
                .item(0).getTextContent());
        var filter = (Element) document.getElementsByTagNameNS(namespace, "filter").item(0);
        assertEquals("com.hmdm.rest.filter.PathParameterFilter",
                filter.getElementsByTagNameNS(namespace, "filter-class").item(0).getTextContent());
    }
}
