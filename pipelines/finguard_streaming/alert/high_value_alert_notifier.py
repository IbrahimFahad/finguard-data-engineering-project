# ---------------------------------------------------------------------------
# Real-time email notifier for high-value transaction alerts.
#
# Streams new rows from the alert table (finguard.gold.high_value_transactions_alert,
# defined in high_value_transactions_alert.py) and sends one email per alert.
# All emails go to EMAIL_RECIPIENT only — never to customer addresses.
#
# The Gmail App Password lives in the Databricks secret scope 'finguard-scope'
# under the key 'gmail_api_key'; it is read directly (never stored in code).
# ---------------------------------------------------------------------------
from pyspark import pipelines as dp
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart

EMAIL_SENDER = "your.email@gmail.com"
EMAIL_RECIPIENT = "your.email@gmail.com"  # every alert is sent here only
SMTP_HOST = "smtp.gmail.com"
SMTP_PORT = 587

# Resolved once at pipeline startup, outside the batch handler.
GMAIL_APP_PASSWORD = dbutils.secrets.get("finguard-scope", "gmail_api_key")


@dp.foreach_batch_sink(name="high_value_alert_email_sink")
def high_value_alert_email_sink(df, batch_id):
    """Send one email per high-value transaction alert in each micro-batch."""
    rows = df.collect()
    if not rows:
        return

    sent, failed = 0, 0
    for row in rows:
        r = row.asDict()
        # All alert emails go to the configured recipient, not to customers.
        to_email = EMAIL_RECIPIENT

        subject = f"🚨 High-Value Transaction Alert - {r.get('alert_id')}"
        html_body = f"""
        <html>
          <body>
            <h2 style="color:#c0392b;">🚨 High-Value Transaction Alert</h2>
            <p>Dear {r.get('customer_name', 'Customer')},</p>
            <p>A transaction exceeding your configured transaction limit was detected.</p>
            <table border="1" cellpadding="6" cellspacing="0">
              <tr><td><b>Alert ID</b></td><td>{r.get('alert_id')}</td></tr>
              <tr><td><b>Alert Type</b></td><td>{r.get('alert_type')}</td></tr>
              <tr><td><b>Alert Time</b></td><td>{r.get('alert_timestamp')}</td></tr>
              <tr><td><b>Customer</b></td><td>{r.get('customer_name')} ({r.get('customer_id')}) — {r.get('customer_email')}</td></tr>
              <tr><td><b>Transaction Amount</b></td><td>{r.get('transaction_amount')} {r.get('currency')}</td></tr>
              <tr><td><b>Transaction Limit</b></td><td>{r.get('transaction_limit')} {r.get('currency')}</td></tr>
              <tr><td><b>Merchant</b></td><td>{r.get('merchant_name')} ({r.get('merchant_category')})</td></tr>
              <tr><td><b>Payment Channel</b></td><td>{r.get('payment_channel')}</td></tr>
              <tr><td><b>Location</b></td><td>{r.get('city')}, {r.get('country')}</td></tr>
              <tr><td><b>Transaction Time</b></td><td>{r.get('transaction_timestamp')}</td></tr>
              <tr><td><b>Status</b></td><td>{r.get('status')}</td></tr>
            </table>
            <p>Please review this activity. If you did not authorize this transaction, contact support immediately.</p>
          </body>
        </html>
        """
        try:
            msg = MIMEMultipart()
            msg["From"] = EMAIL_SENDER
            msg["To"] = to_email
            msg["Subject"] = subject
            msg.attach(MIMEText(html_body, "html"))

            with smtplib.SMTP(SMTP_HOST, SMTP_PORT) as server:
                server.starttls()
                server.login(EMAIL_SENDER, GMAIL_APP_PASSWORD)
                server.send_message(msg)
            sent += 1
            print(f"✅ Email sent for alert {r.get('alert_id')} to {to_email}")
        except Exception as e:
            failed += 1
            print(f"❌ Error sending email for alert {r.get('alert_id')} to {to_email}: {e}")

    print(f"Batch {batch_id}: {sent} email(s) sent, {failed} failed, {len(rows)} alert(s) processed")


@dp.append_flow(name="high_value_alert_email_flow", target="high_value_alert_email_sink")
def high_value_alert_email_flow():
    """Stream new alert rows into the email sink (checkpointed, so each alert is processed once)."""
    return spark.readStream.table("finguard.gold.high_value_transactions_alert")
