# Requirements

1. GmailReader node - a node that can perform the following tasks
    - connect to gmail using oauth credentials and read emails, and maintain cursor to latest read email
    - read email at given cursor/id and save to a temporary folder
    - download email attachment if it exists to the same temporary folder
    - spin off node thread to handle email
2. GmailIntent node - examine email content to understand if it is an invoice inquiry
    - use LangChain4j to work with OpenAPI LLM
    - use LangChain4j Agent feature and LLM to understand whether the email is an invoice inquiry
    - if it is not, then break and resume previous node
    - if it is, then check to see if the email had attachments
    - if it does not, then proceed straight to PaymentDetails lookup node
    - if it has, then branch off to AnalyseAttachment node
3. AnalyseAttachment node - extract invoice details
    - use LangChain4j to work with OpenAPI LLM
    - use LangChain4j and OpenAI OCR capability to extract attachment details
    - use LangChain4j Agent feature and LLM to understand whether the attachment was an invoice
    - if it is not, then skip to PaymentDetails node
    - if it is, then extract invoice info
    - saved payment info in context and proceed to PaymentDetails node
4. PaymentDetails node - look up payment details from API
    - look up payment details from an existing repository, such as an API
    - determine whether:
      - it is paid
      - it is scheduled for payment, and what date
      - it is not recorded, so escalate for human intervention to schedule payment
    - proceed to reply node
5. GmailResponse node - send response back
    - construct an email response based on the outcome of previous step
    - send response to inquirer (original sender) 
6. Exit completed thread to release resources and clean up generated artifacts

Note: If possible, GmailReader should also be triggered by manual intervention, but specifying id to move cursor to, 
for example, to read emails again in case something failed with the previous
