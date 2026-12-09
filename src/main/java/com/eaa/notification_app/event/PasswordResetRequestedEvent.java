package com.eaa.notification_app.event;

import jakarta.validation.constraints.Email;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;

// Mirrors the Authorization Server's PasswordResetRequestedEvent. rawToken is only ever used to
// build the reset link below; it is never persisted, matching the producer's security intent.
public record PasswordResetRequestedEvent(
        @NotNull @Positive Long userId,
        @NotBlank @Email String email,
        @NotBlank String rawToken) {
}
