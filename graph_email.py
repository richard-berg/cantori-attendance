import logging
import os
from dataclasses import replace

from azure.identity.aio import DefaultAzureCredential
from msgraph import GraphServiceClient
from msgraph.generated.models.email_address import EmailAddress
from msgraph.generated.models.body_type import BodyType
from msgraph.generated.models.item_body import ItemBody
from msgraph.generated.models.message import Message
from msgraph.generated.models.recipient import Recipient
from msgraph.generated.users.item.send_mail.send_mail_post_request_body import SendMailPostRequestBody

from report_utils import Email

MSGRAPH_SCOPES = ["https://graph.microsoft.com/.default"]

# App setting: when it contains an email address, every email goes there instead of to its real recipients
REDIRECT_SETTING = "REDIRECT_ALL_EMAIL_TO"


def _apply_redirect(email: Email) -> Email:
    redirect_to = os.environ.get(REDIRECT_SETTING, "").strip()
    if not redirect_to:
        return email

    intended = f"To: {', '.join(email.to)}"
    if email.cc:
        intended += f"; Cc: {', '.join(email.cc)}"
    logging.warning(f"{REDIRECT_SETTING} is set; redirecting email meant for {intended}")
    return replace(email, subject=f"[{intended}] {email.subject}", to=(redirect_to,), cc=())


async def send_email(email: Email):
    email = _apply_redirect(email)

    async with DefaultAzureCredential() as credential:
        client = GraphServiceClient(credentials=credential, scopes=MSGRAPH_SCOPES)

        to_recipients = [Recipient(email_address=EmailAddress(address=a)) for a in email.to]
        cc_recipients = [Recipient(email_address=EmailAddress(address=a)) for a in email.cc]

        request_body = SendMailPostRequestBody(
            message=Message(
                subject=email.subject,
                body=ItemBody(
                    content_type=BodyType.Html,
                    content=email.body,
                ),
                to_recipients=to_recipients,
                cc_recipients=cc_recipients,
            ),
        )

        await client.users.by_user_id("richard.berg@cantorinewyork.com").send_mail.post(request_body)
