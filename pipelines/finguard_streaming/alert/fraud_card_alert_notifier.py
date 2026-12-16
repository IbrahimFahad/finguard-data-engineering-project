# ---------------------------------------------------------------------------
# Real-time email notifier for fraud card alerts.
#
# Streams new rows from the alert table (finguard.gold.fraud_card_alert,
# defined in gold/fraud_card_alert.py) and sends one email per alert.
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


@dp.foreach_batch_sink(name="fraud_card_alert_email_sink")
def fraud_card_alert_email_sink(df, batch_id):
    """Send one email per fraud card alert in each micro-batch."""
    rows = df.collect()
    if not rows:
        return

    sent, failed = 0, 0
    for row in rows:
        r = row.asDict()
        # All alert emails go to the configured recipient, not to customers.
        to_email = EMAIL_RECIPIENT

        subject = f"🚨 Fraud Card Alert - {r.get('alert_id')} ({r.get('risk_level')})"
        html_body = f"""
        <html>
          <body>
            <h2 style="color:#c0392b;">🚨 Fraud Card Alert — Watchlist Match</h2>
            <p>Dear {r.get('customer_name', 'Customer')},</p>
            <p>A transaction was performed with a card that matches the fraud watchlist.</p>
            <table border="1" cellpadding="6" cellspacing="0">
              <tr><td><b>Alert ID</b></td><td>{r.get('alert_id')}</td></tr>
              <tr><td><b>Alert Type</b></td><td>{r.get('alert_type')}</td></tr>
              <tr><td><b>Alert Time</b></td><td>{r.get('alert_timestamp')}</td></tr>
              <tr><td><b>Customer</b></td><td>{r.get('customer_name')} ({r.get('customer_id')}) — {r.get('customer_email')}</td></tr>
              <tr><td><b>Card Number</b></td><td>{r.get('card_number')}</td></tr>
              <tr><td><b>Transaction Amount</b></td><td>{r.get('amount')} {r.get('currency')}</td></tr>
              <tr><td><b>Merchant</b></td><td>{r.get('merchant_name')} ({r.get('merchant_category')})</td></tr>
              <tr><td><b>Payment Channel</b></td><td>{r.get('payment_channel')}</td></tr>
              <tr><td><b>Transaction Type</b></td><td>{r.get('transaction_type')}</td></tr>
              <tr><td><b>Location</b></td><td>{r.get('transaction_city')}, {r.get('transaction_country')}</td></tr>
              <tr><td><b>Transaction Time</b></td><td>{r.get('transaction_timestamp')}</td></tr>
              <tr><td><b>International</b></td><td>{r.get('is_international')}</td></tr>
              <tr><td><b>Transaction Status</b></td><td>{r.get('transaction_status')}</td></tr>
              <tr><td><b>Watchlist ID</b></td><td>{r.get('watchlist_id')}</td></tr>
              <tr><td><b>Watch Type</b></td><td>{r.get('watch_type')}</td></tr>
              <tr><td><b>Risk Level</b></td><td>{r.get('risk_level')}</td></tr>
              <tr><td><b>Recommended Action</b></td><td>{r.get('action')}</td></tr>
              <tr><td><b>Reason</b></td><td>{r.get('reason_code')} — {r.get('reason_description')}</td></tr>
              <tr><td><b>Reported By</b></td><td>{r.get('reported_by')} ({r.get('reported_source')})</td></tr>
            </table>
            <p>Please review this activity immediately. If you did not authorize this transaction, your card may be compromised — contact support and block the card.</p>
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
            print(f"✅ Email sent for fraud alert {r.get('alert_id')} to {to_email}")
        except Exception as e:
            failed += 1
            print(f"❌ Error sending email for fraud alert {r.get('alert_id')} to {to_email}: {e}")

    print(f"Batch {batch_id}: {sent} email(s) sent, {failed} failed, {len(rows)} fraud alert(s) processed")


@dp.append_flow(name="fraud_card_alert_email_flow", target="fraud_card_alert_email_sink")
def fraud_card_alert_email_flow():
    """Stream new fraud card alert rows into the email sink (checkpointed, so each alert is processed once)."""
    return spark.readStream.table("finguard.gold.fraud_card_alert")
