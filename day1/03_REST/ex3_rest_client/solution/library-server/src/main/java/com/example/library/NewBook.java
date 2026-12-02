package com.example.library;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;
import org.eclipse.microprofile.openapi.annotations.media.Schema;

/**
 * Request body of POST /books. The constraints are checked before the method runs;
 * a violation gives HTTP 400 with a list of the wrong fields.
 */
@Schema(description = "A new book")
public record NewBook(

        @Schema(example = "978-0135957059")
        @NotBlank(message = "isbn is required")
        @Pattern(regexp = "\\d{3}-\\d{10}", message = "isbn must look like 978-0135957059")
        String isbn,

        @Schema(example = "The Pragmatic Programmer")
        @NotBlank(message = "title is required")
        @Size(max = 200, message = "title must have at most 200 characters")
        String title) {
}
