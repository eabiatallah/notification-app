package com.eaa.notification_app.service;

import com.eaa.notification_app.event.UserCreatedEvent;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.mail.MailSendException;
import org.springframework.mail.SimpleMailMessage;
import org.springframework.mail.javamail.JavaMailSender;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

class RegistrationEmailServiceTest {

    private final JavaMailSender mailSender = mock(JavaMailSender.class);
    private final RegistrationEmailService service = new RegistrationEmailService(
            mailSender, "notifications@example.com");

    @Test
    void sendsWelcomeMessageToRegisteredEmail() {
        service.sendWelcomeEmail(new UserCreatedEvent(42L, "registered@example.com"));

        var captor = ArgumentCaptor.forClass(SimpleMailMessage.class);
        verify(mailSender).send(captor.capture());
        var message = captor.getValue();
        assertEquals("notifications@example.com", message.getFrom());
        assertArrayEquals(new String[] {"registered@example.com"}, message.getTo());
        assertEquals("Welcome! Your registration is complete", message.getSubject());
        assertEquals("Thank you for registering. Your account has been created successfully.", message.getText());
    }

    @Test
    void doesNotSwallowMailFailure() {
        doThrow(new MailSendException("SMTP unavailable")).when(mailSender).send(any(SimpleMailMessage.class));

        assertThrows(MailSendException.class,
                () -> service.sendWelcomeEmail(new UserCreatedEvent(42L, "registered@example.com")));
    }
}
