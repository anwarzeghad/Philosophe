package com.philosophers.philosopher_service.protocol;

import com.philosophers.philosopher_service.dto.FinishedMessage;
import com.philosophers.philosopher_service.dto.RequestMessage;
import com.philosophers.philosopher_service.dto.TokenMessage;

public interface PeerSender {

    void sendRequest(int peerId, RequestMessage message);

    void sendFinished(int peerId, FinishedMessage message);

    boolean sendToken(int peerId, TokenMessage message);
}
