package com.hmdm.rest.filter;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import jakarta.servlet.FilterChain;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class PathParameterFilterTest {
    @ParameterizedTest
    @ValueSource(strings = {
        "/rest/private;parameter/configurations",
        "/rest/private%3Bparameter/configurations",
        "/rest/private%3bparameter/configurations",
        "/hmdm/rest/private/configurations;parameter",
        "/rest/plugins;parameter/deviceinfo"
    })
    void rejectsPathParametersBeforeDownstreamFilters(String uri) throws Exception {
        HttpServletRequest request = mock(HttpServletRequest.class);
        HttpServletResponse response = mock(HttpServletResponse.class);
        FilterChain chain = mock(FilterChain.class);
        when(request.getRequestURI()).thenReturn(uri);

        new PathParameterFilter().doFilter(request, response, chain);

        verify(response).sendError(HttpServletResponse.SC_BAD_REQUEST);
        verifyNoInteractions(chain);
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "/rest/private/configurations",
        "/hmdm/rest/public/sync/configuration/device-1",
        "/rest/plugins/deviceinfo",
        "/rest/public/files/a%20b.txt",
        "/index.html"
    })
    void preservesOrdinaryRequestsForNormalAuthenticationAndRouting(String uri) throws Exception {
        HttpServletRequest request = mock(HttpServletRequest.class);
        HttpServletResponse response = mock(HttpServletResponse.class);
        FilterChain chain = mock(FilterChain.class);
        when(request.getRequestURI()).thenReturn(uri);

        new PathParameterFilter().doFilter(request, response, chain);

        verify(chain).doFilter(request, response);
        verifyNoInteractions(response);
    }
}
