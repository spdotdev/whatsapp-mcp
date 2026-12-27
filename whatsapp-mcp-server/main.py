import inspect
from typing import List, Dict, Any, Optional
from mcp.server.fastmcp import FastMCP
from whatsapp import (
    search_contacts as whatsapp_search_contacts,
    list_messages as whatsapp_list_messages,
    list_chats as whatsapp_list_chats,
    get_chat as whatsapp_get_chat,
    get_direct_chat_by_contact as whatsapp_get_direct_chat_by_contact,
    get_contact_chats as whatsapp_get_contact_chats,
    get_last_interaction as whatsapp_get_last_interaction,
    get_message_context as whatsapp_get_message_context,
    send_message as whatsapp_send_message,
    send_file as whatsapp_send_file,
    send_audio_message as whatsapp_audio_voice_message,
    download_media as whatsapp_download_media,
    revoke_message as whatsapp_revoke_message,
    list_calls as whatsapp_list_calls,
)

# Initialize FastMCP server
# This server talks to one bridge, the one of the private number. Business messages go from the work number through the
# connector (admin.scuttle.dev/whatsapp/mcp, account "work"), never from here.
NUMBER = "PRIVATE WhatsApp, +31 6 34500328"
mcp = FastMCP(
    "whatsapp",
    instructions=(
        f"Every tool here reads and sends with the {NUMBER}. Never use it for a business message: those go from the "
        "work number, +31 6 1823 3175, through the Scuttle WhatsApp connector with account \"work\"."
    ),
)


def tool(sends: bool = False):
    """Register a tool whose description starts with the number it uses."""
    def register(fn):
        lead = f"[{NUMBER}] " + ("Never for a business message. " if sends else "")
        return mcp.tool(description=lead + inspect.cleandoc(fn.__doc__ or ""))(fn)
    return register



@tool()
def search_contacts(query: str) -> List[Dict[str, Any]]:
    """Search WhatsApp contacts by name or phone number.
    
    Args:
        query: Search term to match against contact names or phone numbers
    """
    contacts = whatsapp_search_contacts(query)
    return contacts

@tool()
def list_messages(
    after: Optional[str] = None,
    before: Optional[str] = None,
    sender_phone_number: Optional[str] = None,
    chat_jid: Optional[str] = None,
    query: Optional[str] = None,
    limit: int = 20,
    page: int = 0,
    include_context: bool = True,
    context_before: int = 1,
    context_after: int = 1
) -> List[Dict[str, Any]]:
    """Get WhatsApp messages matching specified criteria with optional context.
    
    Args:
        after: Optional ISO-8601 formatted string to only return messages after this date
        before: Optional ISO-8601 formatted string to only return messages before this date
        sender_phone_number: Optional phone number to filter messages by sender
        chat_jid: Optional chat JID to filter messages by chat
        query: Optional search term to filter messages by content
        limit: Maximum number of messages to return (default 20)
        page: Page number for pagination (default 0)
        include_context: Whether to include messages before and after matches (default True)
        context_before: Number of messages to include before each match (default 1)
        context_after: Number of messages to include after each match (default 1)
    """
    messages = whatsapp_list_messages(
        after=after,
        before=before,
        sender_phone_number=sender_phone_number,
        chat_jid=chat_jid,
        query=query,
        limit=limit,
        page=page,
        include_context=include_context,
        context_before=context_before,
        context_after=context_after
    )
    return messages

@tool()
def list_chats(
    query: Optional[str] = None,
    limit: int = 20,
    page: int = 0,
    include_last_message: bool = True,
    sort_by: str = "last_active"
) -> List[Dict[str, Any]]:
    """Get WhatsApp chats matching specified criteria.
    
    Args:
        query: Optional search term to filter chats by name or JID
        limit: Maximum number of chats to return (default 20)
        page: Page number for pagination (default 0)
        include_last_message: Whether to include the last message in each chat (default True)
        sort_by: Field to sort results by, either "last_active" or "name" (default "last_active")
    """
    chats = whatsapp_list_chats(
        query=query,
        limit=limit,
        page=page,
        include_last_message=include_last_message,
        sort_by=sort_by
    )
    return chats

@tool()
def get_chat(chat_jid: str, include_last_message: bool = True) -> Dict[str, Any]:
    """Get WhatsApp chat metadata by JID.
    
    Args:
        chat_jid: The JID of the chat to retrieve
        include_last_message: Whether to include the last message (default True)
    """
    chat = whatsapp_get_chat(chat_jid, include_last_message)
    return chat

@tool()
def get_direct_chat_by_contact(sender_phone_number: str) -> Dict[str, Any]:
    """Get WhatsApp chat metadata by sender phone number.
    
    Args:
        sender_phone_number: The phone number to search for
    """
    chat = whatsapp_get_direct_chat_by_contact(sender_phone_number)
    return chat

@tool()
def get_contact_chats(jid: str, limit: int = 20, page: int = 0) -> List[Dict[str, Any]]:
    """Get all WhatsApp chats involving the contact.
    
    Args:
        jid: The contact's JID to search for
        limit: Maximum number of chats to return (default 20)
        page: Page number for pagination (default 0)
    """
    chats = whatsapp_get_contact_chats(jid, limit, page)
    return chats

@tool()
def get_last_interaction(jid: str) -> str:
    """Get most recent WhatsApp message involving the contact.
    
    Args:
        jid: The JID of the contact to search for
    """
    message = whatsapp_get_last_interaction(jid)
    return message

@tool()
def get_message_context(
    message_id: str,
    before: int = 5,
    after: int = 5
) -> Dict[str, Any]:
    """Get context around a specific WhatsApp message.
    
    Args:
        message_id: The ID of the message to get context for
        before: Number of messages to include before the target message (default 5)
        after: Number of messages to include after the target message (default 5)
    """
    context = whatsapp_get_message_context(message_id, before, after)
    return context

@tool(sends=True)
def send_message(
    recipient: str,
    message: str,
    mentions: Optional[List[str]] = None,
    reply_to: Optional[str] = None
) -> Dict[str, Any]:
    """Send a WhatsApp message to a person or group. For group chats use the JID.

    Args:
        recipient: The recipient - either a phone number with country code but no + or other symbols,
                 or a JID (e.g., "123456789@s.whatsapp.net" or a group JID like "123456789@g.us")
        message: The message text to send
        mentions: Optional list of people to really mention (WhatsApp notification, and their name is shown),
                 as phone numbers with country code or JIDs (e.g. "31651053590" or "132890717384852@lid").
                 For each person the message text must contain "@<the same number>" where they should appear,
                 e.g. message "@31651053590 can you check this?" with mentions ["31651053590"]. In groups either
                 the phone number or the long internal number (LID) works. Typing "@Alex" without this list
                 is only plain text and does not mention anyone.
        reply_to: Optional id of a message in the same chat to reply to. The sent message is then a real
                 WhatsApp reply, linked to (and quoting) that message. Get the id from list_messages.
    
    Returns:
        A dictionary containing success status and a status message
    """
    # Validate input
    if not recipient:
        return {
            "success": False,
            "message": "Recipient must be provided"
        }
    
    # Call the whatsapp_send_message function with the unified recipient parameter
    success, status_message = whatsapp_send_message(recipient, message, mentions, reply_to)
    return {
        "success": success,
        "message": status_message,
        "sent_from": NUMBER
    }

@tool(sends=True)
def send_file(recipient: str, media_path: str) -> Dict[str, Any]:
    """Send a file such as a picture, raw audio, video or document via WhatsApp to the specified recipient. For group messages use the JID.
    
    Args:
        recipient: The recipient - either a phone number with country code but no + or other symbols,
                 or a JID (e.g., "123456789@s.whatsapp.net" or a group JID like "123456789@g.us")
        media_path: The absolute path to the media file to send (image, video, document)
    
    Returns:
        A dictionary containing success status and a status message
    """
    
    # Call the whatsapp_send_file function
    success, status_message = whatsapp_send_file(recipient, media_path)
    return {
        "success": success,
        "message": status_message,
        "sent_from": NUMBER
    }

@tool(sends=True)
def send_audio_message(recipient: str, media_path: str) -> Dict[str, Any]:
    """Send any audio file as a WhatsApp audio message to the specified recipient. For group messages use the JID. If it errors due to ffmpeg not being installed, use send_file instead.
    
    Args:
        recipient: The recipient - either a phone number with country code but no + or other symbols,
                 or a JID (e.g., "123456789@s.whatsapp.net" or a group JID like "123456789@g.us")
        media_path: The absolute path to the audio file to send (will be converted to Opus .ogg if it's not a .ogg file)
    
    Returns:
        A dictionary containing success status and a status message
    """
    success, status_message = whatsapp_audio_voice_message(recipient, media_path)
    return {
        "success": success,
        "message": status_message,
        "sent_from": NUMBER
    }

@tool()
def download_media(message_id: str, chat_jid: str) -> Dict[str, Any]:
    """Download media from a WhatsApp message and get the local file path.
    
    Args:
        message_id: The ID of the message containing the media
        chat_jid: The JID of the chat containing the message
    
    Returns:
        A dictionary containing success status, a status message, and the file path if successful
    """
    file_path = whatsapp_download_media(message_id, chat_jid)
    
    if file_path:
        return {
            "success": True,
            "message": "Media downloaded successfully",
            "file_path": file_path
        }
    else:
        return {
            "success": False,
            "message": "Failed to download media"
        }

@tool()
def delete_message(message_id: str, chat_jid: str) -> Dict[str, Any]:
    """Revoke ("delete for everyone") a WhatsApp message you previously sent.

    WhatsApp only allows revoking your OWN messages, and only within its
    delete-for-everyone time window (about 2 days after sending).

    Self-chat gotcha: the "Message yourself" chat has two address forms. The
    revoke is only honored against the @lid JID (e.g. "...@lid"), NOT the
    "<number>@s.whatsapp.net" form — the latter returns success but leaves the
    message on your phone. Use the @lid chat_jid for self-chat deletes.

    Args:
        message_id: The ID of the message to delete (from list_messages)
        chat_jid: The JID of the chat the message is in (e.g. "123456789@s.whatsapp.net")

    Returns:
        A dictionary containing success status and a status message
    """
    if not message_id or not chat_jid:
        return {
            "success": False,
            "message": "Both message_id and chat_jid must be provided"
        }

    success, status_message = whatsapp_revoke_message(message_id, chat_jid)
    return {
        "success": success,
        "message": status_message
    }

@tool()
def list_calls(
    chat_jid: Optional[str] = None,
    after: Optional[str] = None,
    before: Optional[str] = None,
    limit: int = 20,
) -> List[Dict[str, Any]]:
    """List WhatsApp voice/video calls (most recent first).

    Args:
        chat_jid: Optional chat JID to filter calls by chat
        after: Optional ISO-8601 datetime; only calls started at/after this time
        before: Optional ISO-8601 datetime; only calls started at/before this time
        limit: Maximum number of calls to return (default 20)

    Returns a list of calls with: id, chat_jid, caller, call_type (voice/video),
    direction (incoming/outgoing), status (answered/missed/rejected/ringing),
    start_time, end_time, duration_seconds.
    """
    calls = whatsapp_list_calls(chat_jid=chat_jid, after=after, before=before, limit=limit)
    return [
        {
            "id": c.id,
            "chat_jid": c.chat_jid,
            "caller": c.caller,
            "call_type": c.call_type,
            "direction": c.direction,
            "status": c.status,
            "start_time": c.start_time,
            "end_time": c.end_time,
            "duration_seconds": c.duration_seconds,
        }
        for c in calls
    ]

if __name__ == "__main__":
    # Initialize and run the server
    mcp.run(transport='stdio')