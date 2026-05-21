package com.chat.distributedchat;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;


@JsonIgnoreProperties(ignoreUnknown = true)
public class ChatMessage {

    @JsonProperty("message_id") public String messageId;
    @JsonProperty("user")       public String user;
    @JsonProperty("room")       public String room;
    @JsonProperty("text")       public String text;
    @JsonProperty("timestamp")  public String timestamp;

    //chat-events
    @JsonProperty("event_id")   public String eventId;
    @JsonProperty("type")       public String type; 

    public boolean isEvent() {
        return type != null;
    }

    @Override
    public String toString() {
        if (isEvent()) {
            return String.format("[EVENT] %s %s #%s at %s", user, type, room, timestamp);
        }
        return String.format("[%s] %s @ #%s: %s", timestamp, user, room, text);
    }
}
