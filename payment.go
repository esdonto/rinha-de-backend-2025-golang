package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/mux"
)

var STAT SafeHealthStatus

var FIFO SafeQueue
var DEF_PROCESSED, FALL_PROCESSED SafeQueue

func main() {
	STAT = SafeHealthStatus{}

	STAT.SetupTimerCheck()

	r := mux.NewRouter()

	r.HandleFunc("/payments", receivePayment).Methods("POST")
	r.HandleFunc("/payments-summary", sendSummary).Methods("GET")

	http.ListenAndServe(":9999", r)
}

type PaymentIN struct {
	CorrelationId string  `json:"correlationId"`
	Amount        float64 `json:"amount"`
}

type Payment struct {
	CorrelationId uuid.UUID
	Amount        uint
	RequestedAt   time.Time
}

func receivePayment(w http.ResponseWriter, r *http.Request) {
	payTime := time.Now()

	var payJSON PaymentIN
	err := json.NewDecoder(r.Body).Decode(&payJSON)
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		fmt.Fprintf(w, `{"message": "could not parse JSON", "error": "%s"}`, err)
		return
	}

	payId, err := uuid.Parse(payJSON.CorrelationId)
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		fmt.Fprintf(w, `{"message": "could not parse CorrelationId into UUID", "error": "%s"}`, err)
		return
	}
	if payJSON.Amount <= 0.0 {
		w.WriteHeader(http.StatusBadRequest)
		fmt.Fprintf(w, `{"message": "negative or zero amount"}`)
		return
	}
	var payAmount uint = uint(math.Round(payJSON.Amount * 100))

	payment := Payment{
		CorrelationId: payId,
		Amount:        payAmount,
		RequestedAt:   payTime,
	}
	FIFO.Push(payment)

	go Worker()

	w.WriteHeader(http.StatusOK)
	fmt.Fprintf(w, `{"message": "payment processed successfully"}`)
}

type PaymentOUT struct {
	CorrelationId string  `json:"correlationId"`
	Amount        float64 `json:"amount"`
	RequestedAt   string  `json:"requestedAt"`
}

func postPayments(payment Payment, isDefault bool) error {
	payOUT := PaymentOUT{
		CorrelationId: payment.CorrelationId.String(),
		Amount:        float64(payment.Amount) / 100.0,
		RequestedAt:   payment.RequestedAt.Format(time.RFC3339Nano),
	}
	payload, _ := json.Marshal(payOUT)
	url := "http://payment-processor-default:8080/payments"
	if !isDefault {
		url = "http://payment-processor-fallback:8080/payments"
	}
	resp, err := http.Post(url, "application/json", bytes.NewBuffer(payload))
	if err != nil {
		fmt.Printf("erro no envio para o payment processor: %s\n", err)
		return err
	}
	body, _ := io.ReadAll(resp.Body)
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return fmt.Errorf("erro no processamento do pagamento, code:%d, mensagem: %s", resp.StatusCode, body)
	}
	return nil
}

type summaryUnity struct {
	TotalRequests uint    `json:"totalRequests"`
	TotalAmount   float64 `json:"totalAmount"`
}
type summaryOUT struct {
	Default  summaryUnity `json:"default"`
	Fallback summaryUnity `json:"fallback"`
}

func sendSummary(w http.ResponseWriter, r *http.Request) {
	vars := r.URL.Query()
	from, err := time.Parse(time.RFC3339Nano, vars.Get("from"))
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		fmt.Fprintf(w, `{"message": "error in parsing from datetime", "error": "%s"}`, err)
		return
	}
	to, err := time.Parse(time.RFC3339Nano, vars.Get("to"))
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		fmt.Fprintf(w, `{"message": "error in parsing to datetime", "error": "%s"}`, err)
		return
	}

	var nDef, totDef uint
	for _, payment := range DEF_PROCESSED.getSlice() {
		if payment.RequestedAt.After(from) && payment.RequestedAt.Before(to) {
			nDef += 1
			totDef += payment.Amount
		}
	}

	var nFall, totFall uint
	for _, payment := range FALL_PROCESSED.getSlice() {
		if payment.RequestedAt.After(from) && payment.RequestedAt.Before(to) {
			nFall += 1
			totFall += payment.Amount
		}
	}

	a := summaryOUT{
		Default: summaryUnity{
			TotalRequests: nDef,
			TotalAmount:   float64(totDef) / 100.0,
		},
		Fallback: summaryUnity{
			TotalRequests: nFall,
			TotalAmount:   float64(totFall) / 100.0,
		},
	}
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(a)
}

//---------------------------------------------------------
// CHECK HEALTH

type SafeHealthStatus struct {
	mu          sync.Mutex
	defaultEnd  HealthResponse
	fallbackEnd HealthResponse
}

type HealthResponse struct {
	Failing         bool `json:"failing"`
	MinResponseTime int  `json:"minResponseTime"`
}

func (h *SafeHealthStatus) SetupTimerCheck() {
	go func() {
		h.CheckHealth(true)
		for range time.Tick(time.Second * 5) {
			h.CheckHealth(true)
		}
	}()
	go func() {
		h.CheckHealth(false)
		for range time.Tick(time.Second * 5) {
			h.CheckHealth(false)
		}
	}()
}

func (h *SafeHealthStatus) CheckHealth(isDefault bool) error {
	url := "http://payment-processor-default:8080/payments/service-health"
	if !isDefault {
		url = "http://payment-processor-fallback:8080/payments/service-health"
	}
	resp, err := http.Get(url)
	if err != nil {
		return err
	}
	body, err := io.ReadAll(resp.Body)
	defer resp.Body.Close()
	if err != nil {
		return err
	}
	var response HealthResponse
	if err := json.Unmarshal(body, &response); err != nil {
		return err
	} // menos legivel mas eu acho elegante

	h.mu.Lock()
	if isDefault {
		h.defaultEnd = response
		fmt.Printf("Default:  status: %t timing: %d\n", response.Failing, response.MinResponseTime)
	} else {
		h.fallbackEnd = response
		fmt.Printf("Fallback: status: %t timing: %d\n", response.Failing, response.MinResponseTime)
	}
	h.mu.Unlock()
	return nil
}

func (h *SafeHealthStatus) Value() (HealthResponse, HealthResponse) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.defaultEnd, h.fallbackEnd
}

//---------------------------------------------------------
// SAFE FIFO

type SafeQueue struct {
	mu    sync.Mutex
	queue []Payment
}

func (s *SafeQueue) Push(item Payment) {
	s.mu.Lock()
	s.queue = append(s.queue, item)
	s.mu.Unlock()
}

func (s *SafeQueue) Pop() Payment {
	s.mu.Lock()
	defer s.mu.Unlock()
	/*if len(s.queue) == 0 {
		return nil
	}*/ // FUCK IT, THIS SITUATION SHOULD NEVER HAPPEN
	outItem := s.queue[0]
	s.queue = s.queue[1:]
	return outItem
}

func (s *SafeQueue) getSlice() []Payment {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append(make([]Payment, 0, len(s.queue)), s.queue...)
}

//---------------------------------------------------------

func Worker() {
	for {
		healthDef, healthFall := STAT.Value()
		payment := FIFO.Pop()

		if healthDef.Failing {
			if healthFall.Failing {
				// DO NOTHING
			} else {
				err := postPayments(payment, false)
				if err == nil {
					FALL_PROCESSED.Push(payment)
					return
				} else {
					// ERROR IN FALLBACK
				}
			}
		} else {
			// Rodar em Default
			err := postPayments(payment, true)
			if err == nil {
				DEF_PROCESSED.Push(payment)
				return
			} else {
				// ERROR IN DEFAULT
			}
		}
		// RETRY
		FIFO.Push(payment)
	}
}
