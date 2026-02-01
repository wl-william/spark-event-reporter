package com.example.reporter.model;

import java.io.Serializable;
import java.util.List;
import java.util.Map;

/**
 * 火山引擎上报接口请求体模型
 */
public class ReportPayload implements Serializable {
    private static final long serialVersionUID = 1L;

    private User user;
    private Map<String, Object> header;
    private List<Event> events;

    public ReportPayload() {
    }

    public ReportPayload(User user, Map<String, Object> header, List<Event> events) {
        this.user = user;
        this.header = header;
        this.events = events;
    }

    public User getUser() {
        return user;
    }

    public void setUser(User user) {
        this.user = user;
    }

    public Map<String, Object> getHeader() {
        return header;
    }

    public void setHeader(Map<String, Object> header) {
        this.header = header;
    }

    public List<Event> getEvents() {
        return events;
    }

    public void setEvents(List<Event> events) {
        this.events = events;
    }

    /**
     * 用户信息
     */
    public static class User implements Serializable {
        private static final long serialVersionUID = 1L;

        private String user_unique_id;

        public User() {
        }

        public User(String userUniqueId) {
            this.user_unique_id = userUniqueId;
        }

        public String getUser_unique_id() {
            return user_unique_id;
        }

        public void setUser_unique_id(String user_unique_id) {
            this.user_unique_id = user_unique_id;
        }
    }

    /**
     * 事件信息
     */
    public static class Event implements Serializable {
        private static final long serialVersionUID = 1L;

        private String event;
        private String params;
        private Long local_time_ms;

        public Event() {
        }

        public Event(String event, String params, Long localTimeMs) {
            this.event = event;
            this.params = params;
            this.local_time_ms = localTimeMs;
        }

        public String getEvent() {
            return event;
        }

        public void setEvent(String event) {
            this.event = event;
        }

        public String getParams() {
            return params;
        }

        public void setParams(String params) {
            this.params = params;
        }

        public Long getLocal_time_ms() {
            return local_time_ms;
        }

        public void setLocal_time_ms(Long local_time_ms) {
            this.local_time_ms = local_time_ms;
        }
    }
}
