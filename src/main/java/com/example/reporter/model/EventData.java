package com.example.reporter.model;

import java.io.Serializable;

/**
 * Hive表中读取的事件数据模型
 */
public class EventData implements Serializable {
    private static final long serialVersionUID = 1L;

    private String userId;
    private String eventTime;
    private String eventKey;
    private String params;

    public EventData() {
    }

    public EventData(String userId, String eventTime, String eventKey, String params) {
        this.userId = userId;
        this.eventTime = eventTime;
        this.eventKey = eventKey;
        this.params = params;
    }

    public String getUserId() {
        return userId;
    }

    public void setUserId(String userId) {
        this.userId = userId;
    }

    public String getEventTime() {
        return eventTime;
    }

    public void setEventTime(String eventTime) {
        this.eventTime = eventTime;
    }

    public String getEventKey() {
        return eventKey;
    }

    public void setEventKey(String eventKey) {
        this.eventKey = eventKey;
    }

    public String getParams() {
        return params;
    }

    public void setParams(String params) {
        this.params = params;
    }

    @Override
    public String toString() {
        return "EventData{" +
                "userId='" + userId + '\'' +
                ", eventTime='" + eventTime + '\'' +
                ", eventKey='" + eventKey + '\'' +
                ", params='" + params + '\'' +
                '}';
    }
}
