package aslinger.service;

import aslinger.model.Transaction;

public interface AIService {
    boolean isFraud(Transaction tx);
    void close() throws Exception;
}