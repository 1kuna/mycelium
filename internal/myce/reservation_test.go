package myce

func reservationRequest(id, selector, job string) ReservationRequest {
	return ReservationRequest{ReservationOptions: ReservationOptions{ID: id, Selector: selector, Owner: "validation-agent", Reason: "device qualification", MaxLifetime: "2h0m0s"}, Job: job}
}
