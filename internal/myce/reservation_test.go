package myce

// openReservation opens a reservation the way an extension check's spec does.
func openReservation(q *Queue, id, selector, job string) error {
	return q.update(func() error {
		_, err := q.acquireReservation(ReservationRequest{ReservationOptions: ReservationOptions{ID: id, Selector: selector, Owner: "validation-agent", Reason: "device qualification", MaxLifetime: "2h0m0s"}, Job: job})
		q.maintain()
		return err
	})
}
