package com.eaa.notification_app.service;

import com.eaa.notification_app.event.PasswordResetRequestedEvent;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.mail.MailSendException;
import org.springframework.mail.SimpleMailMessage;
import org.springframework.mail.javamail.JavaMailSender;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

class PasswordResetEmailServiceTest {

    private final JavaMailSender mailSender = mock(JavaMailSender.class);
    private final PasswordResetEmailService service = new PasswordResetEmailService(
            mailSender, "notifications@example.com");

    @Test
    void sendsPasswordResetEmailContainingRawToken() {
        service.sendPasswordResetEmail(new PasswordResetRequestedEvent(42L, "registered@example.com", "raw-token-123"));

        var captor = ArgumentCaptor.forClass(SimpleMailMessage.class);
        verify(mailSender).send(captor.capture());
        var message = captor.getValue();
        assertEquals("notifications@example.com", message.getFrom());
        assertArrayEquals(new String[] {"registered@example.com"}, message.getTo());
        assertEquals("Reset your password", message.getSubject());
        assertTrue(message.getText().contains("raw-token-123"));
    }

    @Test
    void doesNotSwallowMailFailure() {
        doThrow(new MailSendException("SMTP unavailable")).when(mailSender).send(any(SimpleMailMessage.class));

        assertThrows(MailSendException.class, () -> service.sendPasswordResetEmail(
                new PasswordResetRequestedEvent(42L, "registered@example.com", "raw-token-123")));
    }
}
