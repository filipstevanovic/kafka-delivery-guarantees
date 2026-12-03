package com.fstevanovic.deliveryguarantees.orderservice.controller;

import com.fstevanovic.deliveryguarantees.orderservice.dto.OrderAcceptedResponse;
import com.fstevanovic.deliveryguarantees.orderservice.service.OrderProducerService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.validation.beanvalidation.LocalValidatorFactoryBean;

import java.math.BigDecimal;
import java.util.UUID;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Standalone MockMvc: no Spring context, no Kafka. Only the web layer's contract is tested
 * here: validation at the edge, and the deliberately un-validated demo endpoint.
 */
class OrderControllerTest {

    OrderProducerService producer;
    MockMvc mvc;

    @BeforeEach
    void setUp() {
        producer = mock(OrderProducerService.class);
        LocalValidatorFactoryBean validator = new LocalValidatorFactoryBean();
        validator.afterPropertiesSet();
        mvc = MockMvcBuilders.standaloneSetup(new OrderController(producer))
                .setValidator(validator)
                .build();
    }

    @Test
    void validOrderIsAcceptedWith202() throws Exception {
        UUID orderId = UUID.randomUUID();
        when(producer.publish(eq("widget"), eq(5), any(BigDecimal.class)))
                .thenReturn(new OrderAcceptedResponse(orderId, UUID.randomUUID(), 1, 42));

        mvc.perform(post("/api/orders").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"sku\":\"widget\",\"quantity\":5,\"amount\":19.99}"))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.orderId").value(orderId.toString()))
                .andExpect(jsonPath("$.partition").value(1))
                .andExpect(jsonPath("$.offset").value(42));
    }

    @Test
    void invalidOrdersAreRejectedBeforeAnythingIsPublished() throws Exception {
        String[] bad = {
                "{\"sku\":\"widget\",\"quantity\":0,\"amount\":19.99}",
                "{\"sku\":\"widget\",\"quantity\":-2,\"amount\":19.99}",
                "{\"sku\":\"\",\"quantity\":5,\"amount\":19.99}",
                "{\"quantity\":5,\"amount\":19.99}",
                "{\"sku\":\"widget\",\"quantity\":5,\"amount\":0}",
                "{\"sku\":\"widget\",\"quantity\":5,\"amount\":-1}",
                "{\"sku\":\"widget\",\"quantity\":5}"
        };

        for (String body : bad) {
            mvc.perform(post("/api/orders").contentType(MediaType.APPLICATION_JSON).content(body))
                    .andExpect(status().isBadRequest());
        }

        verify(producer, never()).publish(anyString(), anyInt(), any());
    }

    @Test
    void rawEndpointSkipsValidationOnPurpose() throws Exception {
        when(producer.publishUnvalidated(eq("gadget"), eq(-2), any(BigDecimal.class)))
                .thenReturn(new OrderAcceptedResponse(UUID.randomUUID(), UUID.randomUUID(), 0, 0));

        mvc.perform(post("/api/orders/raw").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"sku\":\"gadget\",\"quantity\":-2,\"amount\":9.99}"))
                .andExpect(status().isAccepted());

        verify(producer).publishUnvalidated(eq("gadget"), eq(-2), any(BigDecimal.class));
    }
}
