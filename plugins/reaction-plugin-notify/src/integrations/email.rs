use lettre::{
    AsyncSmtpTransport, AsyncTransport, Message, Tokio1Executor,
    message::{Mailbox, header::ContentType},
    transport::smtp::{
        authentication::{Credentials, Mechanism},
        client::{Tls, TlsParameters},
    },
};

use super::NotifyError;
use crate::{config::Receiver, store::Delivery};

pub async fn send(receiver: &Receiver, delivery: &Delivery) -> Result<(), NotifyError> {
    let Receiver::Email {
        common,
        smtp,
        port,
        tls,
        auth,
        username,
        password,
        password_file,
        from,
        to,
        format,
        ..
    } = receiver
    else {
        return Err(NotifyError::permanent(
            "email send called for another receiver",
        ));
    };

    let secret = match (password, password_file) {
        (Some(password), None) => password.clone(),
        (None, Some(path)) => tokio::fs::read_to_string(path)
            .await
            .map(|content| content.trim_end().to_string())
            .map_err(|err| NotifyError::permanent(format!("reading password file: {err}")))?,
        _ => return Err(NotifyError::permanent("invalid email credentials")),
    };

    let from: Mailbox = from
        .parse()
        .map_err(|err| NotifyError::permanent(format!("invalid from address: {err}")))?;
    let mut builder = Message::builder()
        .from(from)
        .subject(delivery.title.clone());
    for address in to {
        let mailbox: Mailbox = address
            .parse()
            .map_err(|err| NotifyError::permanent(format!("invalid recipient: {err}")))?;
        builder = builder.to(mailbox);
    }
    let content_type = match format {
        crate::config::EmailFormat::Text => ContentType::TEXT_PLAIN,
        crate::config::EmailFormat::Html => ContentType::TEXT_HTML,
    };
    let message = builder
        .header(content_type)
        .body(delivery.message.clone())
        .map_err(|err| NotifyError::permanent(format!("building email: {err}")))?;

    let mechanism = match auth {
        crate::config::SmtpAuth::Login => Mechanism::Login,
    };

    let mut builder = AsyncSmtpTransport::<Tokio1Executor>::builder_dangerous(smtp)
        .port(*port)
        .credentials(Credentials::new(username.clone(), secret))
        .authentication(vec![mechanism])
        .timeout(Some(common.timeout));
    match tls {
        crate::config::SmtpTls::None => (),
        crate::config::SmtpTls::Starttls | crate::config::SmtpTls::Tls => {
            let parameters = TlsParameters::new_rustls(smtp.clone())
                .map_err(|err| NotifyError::permanent(format!("TLS setup failed: {err}")))?;
            let mode = match tls {
                crate::config::SmtpTls::Starttls => Tls::Required(parameters),
                _ => Tls::Wrapper(parameters),
            };
            builder = builder.tls(mode);
        }
    }
    let transport = builder.build();

    transport.send(message).await.map_err(|err| NotifyError {
        transient: err.is_transient() || !err.is_permanent(),
        message: format!("SMTP error: {err}"),
    })?;
    Ok(())
}
