package com.lab.order.dto;

import io.swagger.v3.oas.annotations.media.Schema;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
@Schema(description = "Order request data transfer object")
public class OrderDTO {

    @Schema(description = "Name of the product", example = "Laptop", required = true)
    private String productName;

    @Schema(description = "Quantity of the product", example = "2", required = true, minimum = "1")
    private Integer quantity;

    @Schema(description = "Price of the product", example = "1299.99", required = true)
    private Double price;

    @Schema(description = "Customer email address", example = "customer@example.com", required = true)
    private String customerEmail;
}

